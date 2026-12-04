//! Iceberg REST catalogs, as SQL catalogs.
//!
//! A configured catalog is a DataFusion catalog whose schemas are the REST
//! catalog's namespaces (levels joined by `.`) and whose tables are theirs.
//! Every query asks the catalog for the table, so it reads the snapshot
//! that is current when it is planned. Listing namespaces and tables is
//! synchronous in DataFusion, so the lists `SHOW TABLES` and
//! `information_schema` see are fetched in the background, at start and
//! after a table the lists lack is read.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use datafusion::catalog::{CatalogProvider, SchemaProvider, TableProvider};
use datafusion::common::{DataFusionError, Result, exec_datafusion_err, plan_err};
use serde_json::Value;
use tokio::sync::{Mutex, OnceCell};

use super::IcebergTable;
use super::metadata::TableMetadata;
use crate::config::IcebergCatalogConfig;

/// Namespaces and their tables, as last listed.
type Listing = BTreeMap<String, Vec<String>>;

#[derive(Debug)]
pub struct RestCatalog {
    client: Arc<RestClient>,
    listing: Arc<RwLock<Listing>>,
    views: bool,
}

impl RestCatalog {
    /// A catalog for `config`. `views` reads strings as views, as the
    /// session's Parquet scans do. Starts listing the catalog's tables in
    /// the background; a catalog that cannot be reached is reported when a
    /// query names one of its tables.
    pub fn new(config: &IcebergCatalogConfig, views: bool) -> Result<Self> {
        let catalog = Self {
            client: Arc::new(RestClient::new(config)?),
            listing: Arc::new(RwLock::new(Listing::new())),
            views,
        };
        catalog.refresh();
        Ok(catalog)
    }

    fn refresh(&self) {
        refresh(Arc::clone(&self.client), Arc::clone(&self.listing));
    }
}

fn refresh(client: Arc<RestClient>, listing: Arc<RwLock<Listing>>) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    runtime.spawn(async move {
        match client.list_all().await {
            Ok(listed) => {
                if let Ok(mut listing) = listing.write() {
                    *listing = listed;
                }
            }
            Err(error) => eprintln!("listing Iceberg catalog {}: {error}", client.uri),
        }
    });
}

impl CatalogProvider for RestCatalog {
    fn schema_names(&self) -> Vec<String> {
        self.listing
            .read()
            .map(|listing| listing.keys().cloned().collect())
            .unwrap_or_default()
    }

    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        // Any name: whether the namespace exists is the catalog's to say
        // when a table in it is read.
        Some(Arc::new(RestNamespace {
            client: Arc::clone(&self.client),
            listing: Arc::clone(&self.listing),
            namespace: name.to_string(),
            views: self.views,
        }))
    }

    fn register_schema(
        &self,
        _name: &str,
        _schema: Arc<dyn SchemaProvider>,
    ) -> Result<Option<Arc<dyn SchemaProvider>>> {
        plan_err!("Iceberg REST catalogs are read-only")
    }
}

#[derive(Debug)]
struct RestNamespace {
    client: Arc<RestClient>,
    listing: Arc<RwLock<Listing>>,
    namespace: String,
    views: bool,
}

#[async_trait]
impl SchemaProvider for RestNamespace {
    fn table_names(&self) -> Vec<String> {
        self.listing
            .read()
            .ok()
            .and_then(|listing| listing.get(&self.namespace).cloned())
            .unwrap_or_default()
    }

    async fn table(&self, name: &str) -> Result<Option<Arc<dyn TableProvider>>> {
        let Some((location, metadata)) = self.client.load_table(&self.namespace, name).await?
        else {
            return Ok(None);
        };
        if !self.table_exist(name) {
            refresh(Arc::clone(&self.client), Arc::clone(&self.listing));
        }
        Ok(Some(Arc::new(IcebergTable::at(
            &location, &metadata, self.views,
        )?)))
    }

    fn register_table(
        &self,
        _name: String,
        _table: Arc<dyn TableProvider>,
    ) -> Result<Option<Arc<dyn TableProvider>>> {
        plan_err!("Iceberg REST catalogs are read-only")
    }

    fn table_exist(&self, name: &str) -> bool {
        self.table_names().iter().any(|table| table == name)
    }
}

/// How requests are authorized.
enum Auth {
    None,
    Token(String),
    /// OAuth2 client credentials, exchanged at `endpoint` for a token that
    /// is kept until the catalog refuses it.
    Credential {
        endpoint: String,
        client_id: String,
        client_secret: String,
        scope: String,
        token: Mutex<Option<String>>,
    },
}

struct RestClient {
    http: reqwest::Client,
    uri: String,
    warehouse: Option<String>,
    auth: Auth,
    /// What the catalog's `/v1/config` says.
    settings: OnceCell<Settings>,
}

/// What a catalog's config says about its paths.
struct Settings {
    /// The path prefix, as `/<prefix>`, or empty.
    prefix: String,
    /// What joins a namespace's levels in paths: the unit separator, unless
    /// the catalog names another.
    separator: String,
}

impl fmt::Debug for RestClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Without the credentials.
        f.debug_struct("RestClient")
            .field("uri", &self.uri)
            .finish()
    }
}

impl RestClient {
    fn new(config: &IcebergCatalogConfig) -> Result<Self> {
        let uri = config.uri.trim_end_matches('/').to_string();
        let auth = match (&config.token, &config.credential) {
            (Some(token), _) => Auth::Token(token.clone()),
            (None, Some(credential)) => {
                let (client_id, client_secret) = credential
                    .split_once(':')
                    .ok_or_else(|| exec_datafusion_err!("credential is client_id:client_secret"))?;
                Auth::Credential {
                    endpoint: config
                        .oauth_uri
                        .clone()
                        .unwrap_or_else(|| format!("{uri}/v1/oauth/tokens")),
                    client_id: client_id.to_string(),
                    client_secret: client_secret.to_string(),
                    scope: config.scope.clone(),
                    token: Mutex::new(None),
                }
            }
            (None, None) => Auth::None,
        };
        let http = reqwest::Client::builder()
            .build()
            .map_err(|error| http_error(&uri, error))?;
        Ok(Self {
            http,
            uri,
            warehouse: config.warehouse.clone(),
            auth,
            settings: OnceCell::new(),
        })
    }

    /// The table's metadata file and contents, or `None` when the catalog
    /// has no such table.
    async fn load_table(
        &self,
        namespace: &str,
        table: &str,
    ) -> Result<Option<(String, TableMetadata)>> {
        let path = format!(
            "namespaces/{}/tables/{}",
            self.namespace_path(namespace).await?,
            encode(table)
        );
        let Some(response) = self.get(&path).await? else {
            return Ok(None);
        };
        let location = response
            .get("metadata-location")
            .and_then(Value::as_str)
            .ok_or_else(|| {
                exec_datafusion_err!(
                    "Iceberg catalog {} sent no metadata location for {namespace}.{table}",
                    self.uri
                )
            })?;
        let metadata = response.get("metadata").cloned().unwrap_or(Value::Null);
        let metadata: TableMetadata = serde_json::from_value(metadata).map_err(|error| {
            exec_datafusion_err!(
                "Iceberg catalog {} sent invalid metadata for {namespace}.{table}: {error}",
                self.uri
            )
        })?;
        Ok(Some((location.to_string(), metadata)))
    }

    /// Every namespace and its tables.
    async fn list_all(&self) -> Result<Listing> {
        let mut listing = Listing::new();
        let mut pending = vec![None::<Vec<String>>];
        while let Some(parent) = pending.pop() {
            let query = match &parent {
                Some(levels) => format!("parent={}", self.namespace_path(&levels.join(".")).await?),
                None => String::new(),
            };
            for page in self.pages("namespaces", &query).await? {
                for levels in page
                    .get("namespaces")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    let levels: Vec<String> = levels
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|level| level.as_str().map(str::to_string))
                        .collect();
                    // A catalog without nested namespaces may answer a
                    // `parent` query with the top level again.
                    if levels.is_empty() || parent.as_ref().is_some_and(|p| levels.len() <= p.len())
                    {
                        continue;
                    }
                    let name = levels.join(".");
                    if listing.contains_key(&name) {
                        continue;
                    }
                    let tables = self.tables(&name).await?;
                    listing.insert(name, tables);
                    pending.push(Some(levels));
                }
            }
        }
        Ok(listing)
    }

    async fn tables(&self, namespace: &str) -> Result<Vec<String>> {
        let path = format!(
            "namespaces/{}/tables",
            self.namespace_path(namespace).await?
        );
        let mut tables = Vec::new();
        for page in self.pages(&path, "").await? {
            for identifier in page
                .get("identifiers")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if let Some(name) = identifier.get("name").and_then(Value::as_str) {
                    tables.push(name.to_string());
                }
            }
        }
        tables.sort();
        Ok(tables)
    }

    /// Every page of a listing.
    async fn pages(&self, path: &str, query: &str) -> Result<Vec<Value>> {
        let mut pages = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut parameters: Vec<String> = Vec::new();
            if !query.is_empty() {
                parameters.push(query.to_string());
            }
            if let Some(token) = &token {
                parameters.push(format!("pageToken={}", encode(token)));
            }
            let full = if parameters.is_empty() {
                path.to_string()
            } else {
                format!("{path}?{}", parameters.join("&"))
            };
            let Some(page) = self.get(&full).await? else {
                return Ok(pages);
            };
            token = page
                .get("next-page-token")
                .and_then(Value::as_str)
                .filter(|token| !token.is_empty())
                .map(str::to_string);
            pages.push(page);
            if token.is_none() {
                return Ok(pages);
            }
        }
    }

    /// GETs `path` under the catalog's prefix: the JSON response, or `None`
    /// for 404.
    async fn get(&self, path: &str) -> Result<Option<Value>> {
        let prefix = &self.settings().await?.prefix;
        let url = format!("{}/v1{prefix}/{path}", self.uri);
        self.request(&url).await
    }

    async fn settings(&self) -> Result<&Settings> {
        self.settings
            .get_or_try_init(|| self.fetch_settings())
            .await
    }

    /// A namespace (levels joined by `.`) as a URL path segment.
    async fn namespace_path(&self, namespace: &str) -> Result<String> {
        let separator = &self.settings().await?.separator;
        Ok(namespace
            .split('.')
            .map(encode)
            .collect::<Vec<_>>()
            .join(separator))
    }

    async fn fetch_settings(&self) -> Result<Settings> {
        let url = match &self.warehouse {
            Some(warehouse) => format!("{}/v1/config?warehouse={}", self.uri, encode(warehouse)),
            None => format!("{}/v1/config", self.uri),
        };
        let config = self.request(&url).await?.unwrap_or(Value::Null);
        Ok(settings(&config))
    }

    async fn request(&self, url: &str) -> Result<Option<Value>> {
        let mut retried = false;
        loop {
            let mut request = self.http.get(url);
            if let Some(token) = self.token(false).await? {
                request = request.bearer_auth(token);
            }
            let response = request
                .send()
                .await
                .map_err(|error| http_error(url, error))?;
            let status = response.status();
            // A token that has expired: fetch another, once.
            if status == reqwest::StatusCode::UNAUTHORIZED
                && !retried
                && matches!(self.auth, Auth::Credential { .. })
            {
                self.token(true).await?;
                retried = true;
                continue;
            }
            if status == reqwest::StatusCode::NOT_FOUND {
                return Ok(None);
            }
            let body = response
                .bytes()
                .await
                .map_err(|error| http_error(url, error))?;
            if !status.is_success() {
                return Err(exec_datafusion_err!(
                    "Iceberg catalog {url} answered {status}: {}",
                    error_message(&body)
                ));
            }
            return serde_json::from_slice(&body).map(Some).map_err(|error| {
                exec_datafusion_err!("Iceberg catalog {url} sent invalid JSON: {error}")
            });
        }
    }

    /// The bearer token to send, fetched anew when `renew` is set.
    async fn token(&self, renew: bool) -> Result<Option<String>> {
        match &self.auth {
            Auth::None => Ok(None),
            Auth::Token(token) => Ok(Some(token.clone())),
            Auth::Credential {
                endpoint,
                client_id,
                client_secret,
                scope,
                token,
            } => {
                let mut token = token.lock().await;
                if renew || token.is_none() {
                    let body = url::form_urlencoded::Serializer::new(String::new())
                        .append_pair("grant_type", "client_credentials")
                        .append_pair("client_id", client_id)
                        .append_pair("client_secret", client_secret)
                        .append_pair("scope", scope)
                        .finish();
                    let response = self
                        .http
                        .post(endpoint)
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .body(body)
                        .send()
                        .await
                        .map_err(|error| http_error(endpoint, error))?;
                    let status = response.status();
                    let body = response
                        .bytes()
                        .await
                        .map_err(|error| http_error(endpoint, error))?;
                    if !status.is_success() {
                        return Err(exec_datafusion_err!(
                            "Iceberg catalog token endpoint {endpoint} answered {status}: {}",
                            error_message(&body)
                        ));
                    }
                    let issued = serde_json::from_slice::<Value>(&body)
                        .ok()
                        .and_then(|v| v.get("access_token")?.as_str().map(str::to_string))
                        .ok_or_else(|| {
                            exec_datafusion_err!(
                                "Iceberg catalog token endpoint {endpoint} sent no access_token"
                            )
                        })?;
                    *token = Some(issued);
                }
                Ok(token.clone())
            }
        }
    }
}

/// The settings a catalog's config response gives, overrides first.
fn settings(config: &Value) -> Settings {
    let setting = |name: &str| {
        ["overrides", "defaults"]
            .iter()
            .find_map(|key| config.get(key)?.get(name)?.as_str())
            .filter(|value| !value.is_empty())
    };
    Settings {
        prefix: setting("prefix")
            .map(|prefix| format!("/{}", prefix.trim_matches('/')))
            .unwrap_or_default(),
        // Given already encoded, as it goes into paths.
        separator: setting("namespace-separator").unwrap_or("%1F").to_string(),
    }
}

/// Percent-encodes everything but unreserved characters.
fn encode(text: &str) -> String {
    let mut encoded = String::new();
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            encoded.push(char::from(byte));
        } else {
            encoded.push_str(&format!("%{byte:02X}"));
        }
    }
    encoded
}

/// The message of a REST error response, or the body as text.
fn error_message(body: &[u8]) -> String {
    serde_json::from_slice::<Value>(body)
        .ok()
        .and_then(|value| {
            value
                .get("error")?
                .get("message")?
                .as_str()
                .map(str::to_string)
        })
        .unwrap_or_else(|| String::from_utf8_lossy(body).chars().take(200).collect())
}

fn http_error(url: &str, error: reqwest::Error) -> DataFusionError {
    exec_datafusion_err!("Iceberg catalog request to {url} failed: {error}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_encoded_for_paths() {
        assert_eq!(encode("my table/1"), "my%20table%2F1");
    }

    #[test]
    fn reads_the_prefix_and_separator_from_the_config() {
        let plain = settings(&serde_json::json!({"defaults": {}, "overrides": {}}));
        assert_eq!(
            (plain.prefix.as_str(), plain.separator.as_str()),
            ("", "%1F")
        );
        let named = settings(&serde_json::json!({
            "defaults": {"prefix": "ignored"},
            "overrides": {"prefix": "/wh/", "namespace-separator": "%2E"}
        }));
        assert_eq!(
            (named.prefix.as_str(), named.separator.as_str()),
            ("/wh", "%2E")
        );
    }

    #[test]
    fn error_messages_come_from_the_error_body() {
        assert_eq!(
            error_message(br#"{"error": {"message": "no such table", "code": 404}}"#),
            "no such table"
        );
        assert_eq!(error_message(b"bad gateway"), "bad gateway");
    }
}

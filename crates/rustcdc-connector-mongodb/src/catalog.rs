use anyhow::{anyhow, Context, Result};
use async_trait::async_trait;
use futures::StreamExt;
use mongodb::bson::{doc, Document};
use tracing::debug;
use rustcdc_connector_api::CatalogClient;
use rustcdc_protocol::ResourceId;
use rustcdc_schema::{ColumnSchema, TableSchema};

use crate::bson_conv::{infer_mongo_field_types, parse_filter_doc};
use crate::client::MongoDbConnector;

pub(crate) fn format_mongo_hello_fingerprint(hello: &Document) -> Option<String> {
    let set_name = hello
        .get_str("setName")
        .ok()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let mut hosts: Vec<String> = hello
        .get_array("hosts")
        .ok()
        .map(|arr| {
            arr.iter()
                .filter_map(|b| b.as_str().map(|s| s.trim().to_ascii_lowercase()))
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    hosts.sort();
    hosts.dedup();
    let me = hello
        .get_str("me")
        .ok()
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    match (set_name, hosts.is_empty(), me) {
        (Some(rs), false, _) => Some(format!("mongo:rs={}|hosts={}", rs, hosts.join(","))),
        (Some(rs), true, Some(m)) => Some(format!("mongo:rs={}|me={}", rs, m)),
        (Some(rs), true, None) => Some(format!("mongo:rs={}", rs)),
        (None, false, _) => Some(format!("mongo:hosts={}", hosts.join(","))),
        (None, true, Some(m)) => Some(format!("mongo:me={}", m)),
        (None, true, None) => None,
    }
}

#[async_trait]
impl CatalogClient for MongoDbConnector {
    async fn ping(&self) -> Result<()> {
        let client = self.get_client().await?;
        let db = self.resolve_db_name("_default");
        tokio::time::timeout(self.timeout, client.database(&db).run_command(doc! { "ping": 1 }))
            .await
            .map_err(|_| anyhow!("MongoDB ping timed out after {}s", self.timeout.as_secs()))??;
        debug!("MongoDB ping ok: {}:{}", self.ds.host, self.ds.port);
        Ok(())
    }

    async fn list_namespaces(&self) -> Result<Vec<String>> {
        let client = self.get_client().await?;
        let mut names = tokio::time::timeout(self.timeout, client.list_database_names())
            .await
            .map_err(|_| anyhow!("MongoDB list_database_names timed out"))??;
        names.retain(|n| !matches!(n.as_str(), "admin" | "local" | "config"));
        names.sort();
        Ok(names)
    }

    async fn list_resources(&self, namespace: &str) -> Result<Vec<String>> {
        let client = self.get_client().await?;
        let db_name = self.resolve_db_name(namespace);
        let mut cols = tokio::time::timeout(
            self.timeout,
            client.database(&db_name).list_collection_names(),
        )
        .await
        .map_err(|_| anyhow!("MongoDB list_collection_names timed out on '{}'", db_name))??;
        cols.retain(|c| !c.starts_with("system."));
        cols.sort();
        Ok(cols)
    }

    async fn introspect_schema(&self, resource: &ResourceId) -> Result<TableSchema> {
        let client = self.get_client().await?;
        let db_name = self.resolve_db(resource);
        let coll = client.database(&db_name).collection::<Document>(&resource.name);
        let mut cursor = tokio::time::timeout(
            self.timeout,
            coll.find(doc! {}).limit(50).max_time(self.timeout),
        )
        .await
        .map_err(|_| anyhow!("MongoDB introspect_schema find timed out on {}", resource))??;
        let mut sampled_docs = Vec::new();
        while let Some(doc_res) = tokio::time::timeout(self.timeout, cursor.next())
            .await
            .map_err(|_| anyhow!("MongoDB introspect_schema cursor timed out on {}", resource))?
        {
            if let Ok(d) = doc_res {
                sampled_docs.push(d);
            }
        }
        let field_types = infer_mongo_field_types(&sampled_docs);
        let mut columns = Vec::with_capacity(field_types.len());
        for (name, dt) in field_types {
            let mut c = ColumnSchema::from_raw_type(name.clone(), dt);
            if name == "_id" {
                c.is_primary_key = true;
                c.nullable = false;
                c.pk_ordinal = Some(1);
            }
            columns.push(c);
        }
        Ok(TableSchema {
            database: db_name,
            table: resource.name.clone(),
            columns,
            primary_keys: vec!["_id".to_string()],
            unique_keys: Vec::new(),
            comment: None,
            table_model: Some("MONGODB".to_string()),
        })
    }

    async fn count_rows(&self, resource: &ResourceId, filter: Option<&str>) -> Result<Option<i64>> {
        let client = self.get_client().await?;
        let db_name = self.resolve_db(resource);
        let coll = client.database(&db_name).collection::<Document>(&resource.name);
        let filter_doc = parse_filter_doc(filter)?;
        let cnt = if filter_doc.is_empty() {
            tokio::time::timeout(
                self.timeout,
                coll.estimated_document_count().max_time(self.timeout),
            )
            .await
            .map_err(|_| anyhow!("MongoDB estimated_document_count timed out on {}", resource))??
        } else {
            tokio::time::timeout(
                self.timeout,
                coll.count_documents(filter_doc).max_time(self.timeout),
            )
            .await
            .map_err(|_| anyhow!("MongoDB count_documents timed out on {}", resource))??
        };
        Ok(Some(cnt as i64))
    }

    async fn cluster_fingerprint(&self) -> Result<Option<String>> {
        let client = self.get_client().await?;
        let hello = tokio::time::timeout(
            self.timeout,
            client.database("admin").run_command(doc! { "hello": 1 }),
        )
        .await
        .map_err(|_| anyhow!("MongoDB hello command timed out"))?
        .context("MongoDB hello command failed")?;
        Ok(format_mongo_hello_fingerprint(&hello))
    }
}

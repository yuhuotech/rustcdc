use anyhow::{anyhow, Result};
use async_trait::async_trait;
use futures::StreamExt;
use mongodb::bson::Document;
use serde::{Deserialize, Serialize};
use rustcdc_connector_api::{BatchCallback, BatchSource, CatalogClient, SplitPlan};
use rustcdc_protocol::ResourceId;

use crate::bson_conv::{doc_to_row, parse_filter_doc};
use crate::client::MongoDbConnector;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct MongoSplitSpec {
    filter_json: Option<String>,
}

#[async_trait]
impl BatchSource for MongoDbConnector {
    async fn plan_splits(
        &self,
        resource: &ResourceId,
        _split_key: Option<&str>,
        filter: Option<&str>,
        _concurrency: u32,
    ) -> Result<Vec<SplitPlan>> {
        let est = self
            .count_rows(resource, filter)
            .await
            .ok()
            .flatten()
            .map(|n| n.max(0) as u64);
        Ok(vec![SplitPlan {
            split_id: 0,
            description: format!("mongodb {} scan", resource),
            spec: serde_json::to_value(MongoSplitSpec {
                filter_json: filter.map(String::from),
            })?,
            estimated_rows: est,
        }])
    }

    async fn read_split(
        &self,
        resource: &ResourceId,
        columns: &[String],
        split: &SplitPlan,
        batch_size: usize,
        on_batch: &mut BatchCallback<'_>,
    ) -> Result<u64> {
        let client = self.get_client().await?;
        let db_name = self.resolve_db(resource);
        let spec: MongoSplitSpec = serde_json::from_value(split.spec.clone())?;
        let filter_doc = parse_filter_doc(spec.filter_json.as_deref())?;
        let coll = client.database(&db_name).collection::<Document>(&resource.name);
        let mut cursor = tokio::time::timeout(self.timeout, coll.find(filter_doc))
            .await
            .map_err(|_| anyhow!("MongoDB read_split find timed out on {}", resource))??;

        let mut buf = Vec::with_capacity(batch_size.clamp(1, 10_000));
        let mut total = 0u64;
        while let Some(doc_res) = tokio::time::timeout(self.timeout, cursor.next())
            .await
            .map_err(|_| anyhow!("MongoDB read_split cursor next timed out on {}", resource))?
        {
            let doc = doc_res?;
            buf.push(doc_to_row(&doc, columns));
            total += 1;
            if buf.len() >= batch_size.max(1) {
                let b = std::mem::take(&mut buf);
                on_batch(b).await?;
            }
        }
        if !buf.is_empty() {
            on_batch(buf).await?;
        }
        Ok(total)
    }
}

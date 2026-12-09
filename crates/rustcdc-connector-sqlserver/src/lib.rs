pub mod client;
pub mod hierarchyid;
pub mod types;

pub use client::*;
pub use hierarchyid::*;
pub use types::*;

use anyhow::Result;
use std::sync::Arc;
use rustcdc_connector_api::{
    BatchSink, BatchSource, CatalogClient, ConnectorCapabilities, ConnectorFactory, StreamingSource,
};
use rustcdc_protocol::{DataSourceSpec, EffectiveAdvancedParams, EngineType};

pub struct SqlServerConnectorFactory;

impl ConnectorFactory for SqlServerConnectorFactory {
    fn engine_type(&self) -> EngineType {
        EngineType::Sqlserver
    }

    fn capabilities(&self) -> ConnectorCapabilities {
        ConnectorCapabilities {
            batch_source: true,
            batch_sink: true,
            streaming_source: true,
            streaming_sink: true,
            supports_ddl: true,
            supports_upsert: true,
            supports_delete: true,
        }
    }

    fn create_catalog(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn CatalogClient>> {
        Ok(Arc::new(SqlServerConnector::new(ds, adv)?))
    }

    fn create_batch_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSource>> {
        Ok(Arc::new(SqlServerConnector::new(ds, adv)?))
    }

    fn create_streaming_source(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn StreamingSource>> {
        Ok(Arc::new(SqlServerConnector::new(ds, adv)?))
    }

    fn create_batch_sink(
        &self,
        ds: &DataSourceSpec,
        adv: &EffectiveAdvancedParams,
    ) -> Result<Arc<dyn BatchSink>> {
        Ok(Arc::new(SqlServerConnector::new(ds, adv)?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustcdc_protocol::{CellValue, RowRecord, WriteMode};
    use rustcdc_schema::{ColumnSchema, TableSchema};

    #[test]
    fn builds_mssql_merge_all_pk_identity_spatial_and_composite_cursor() {
        let mut id_col = ColumnSchema::from_raw_type("id", "bigint");
        id_col.is_primary_key = true;
        id_col.is_identity = true;
        let geo_col = ColumnSchema::from_raw_type("loc", "geometry");
        let hid_col = ColumnSchema::from_raw_type("path", "hierarchyid");
        let name_col = ColumnSchema::from_raw_type("name", "nvarchar(100)");

        let ts = TableSchema {
            database: "dbo".into(),
            table: "places".into(),
            columns: vec![id_col, geo_col, hid_col, name_col],
            primary_keys: vec!["id".into()],
            unique_keys: vec![],
            comment: None,
            table_model: Some("SQLSERVER".into()),
        };

        let row = RowRecord {
            columns: vec!["id".into(), "loc".into(), "path".into(), "name".into()],
            values: vec![
                CellValue::Int(10),
                CellValue::String("POINT (121.47 31.23) | 4326".into()),
                CellValue::String("/1/2/".into()),
                CellValue::String("Shanghai".into()),
            ],
        };
        let (sql, params, needs_id) = build_mssql_upsert_sql(
            "dbo",
            "places",
            &row.columns,
            &ts.primary_keys,
            &[&row],
            WriteMode::Upsert,
            Some(&ts),
        );
        assert!(needs_id);
        assert!(sql.ends_with(';'));
        assert!(sql.contains("geometry::STGeomFromText"));
        assert!(sql.contains("hierarchyid::Parse"));
        assert!(sql.contains("WHEN MATCHED THEN UPDATE SET t.[loc] = s.[loc]"));
        assert!(!sql.contains("t.[id] = s.[id],"));
        assert_eq!(params.len(), 5); // id, wkt, srid, path, name

        // All-PK join table must omit WHEN MATCHED THEN UPDATE
        let edge_row = RowRecord {
            columns: vec!["u".into(), "r".into()],
            values: vec![CellValue::Int(1), CellValue::Int(2)],
        };
        let (edge_sql, _, _) = build_mssql_upsert_sql(
            "dbo",
            "user_roles",
            &edge_row.columns,
            &["u".into(), "r".into()],
            &[&edge_row],
            WriteMode::Upsert,
            None,
        );
        assert!(!edge_sql.contains("WHEN MATCHED"));
        assert!(edge_sql.contains("WHEN NOT MATCHED THEN INSERT"));

        // Composite PK keyset pagination
        let (pred, cparams) = build_mssql_composite_cursor_predicate(
            &["tenant_id".into(), "order_id".into()],
            &["7".into(), "99".into()],
            1,
        );
        assert_eq!(
            pred,
            "(([tenant_id] > @P1) OR ([tenant_id] = @P2 AND [order_id] > @P3))"
        );
        assert_eq!(cparams, vec!["7", "7", "99"]);
    }
}

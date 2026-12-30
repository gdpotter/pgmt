//! SQL rendering for materialized view operations

use crate::catalog::id::DbObjectId;
use crate::diff::operations::MaterializedViewOperation;
use crate::render::sql::index::render_storage_parameters;
use crate::render::{RenderedSql, SqlRenderer, quote_ident};

impl SqlRenderer for MaterializedViewOperation {
    fn to_sql(&self) -> Vec<RenderedSql> {
        let name =
            |schema: &str, name: &str| format!("{}.{}", quote_ident(schema), quote_ident(name));
        let sql = match self {
            Self::Create {
                schema,
                name: view,
                definition,
                storage_parameters,
                populated,
            } => {
                let with = match storage_parameters.is_empty() {
                    true => String::new(),
                    false => format!(" WITH ({})", render_storage_parameters(storage_parameters)),
                };
                format!(
                    "CREATE MATERIALIZED VIEW {}{with} AS\n{}{};",
                    name(schema, view),
                    definition.trim_end_matches(';'),
                    if *populated { "" } else { "\nWITH NO DATA" }
                )
            }
            Self::Drop { schema, name: view } => {
                format!("DROP MATERIALIZED VIEW {};", name(schema, view))
            }
            Self::Refresh { schema, name: view } => {
                format!("REFRESH MATERIALIZED VIEW {};", name(schema, view))
            }
            Self::SetStorageParameters {
                schema,
                name: view,
                parameters,
            } => format!(
                "ALTER MATERIALIZED VIEW {} SET ({});",
                name(schema, view),
                render_storage_parameters(parameters)
            ),
            Self::ResetStorageParameters {
                schema,
                name: view,
                parameters,
            } => format!(
                "ALTER MATERIALIZED VIEW {} RESET ({});",
                name(schema, view),
                parameters.join(", ")
            ),
        };
        vec![RenderedSql::new(sql)]
    }

    fn db_object_id(&self) -> DbObjectId {
        match self {
            Self::Create { schema, name, .. }
            | Self::Drop { schema, name }
            | Self::Refresh { schema, name }
            | Self::SetStorageParameters { schema, name, .. }
            | Self::ResetStorageParameters { schema, name, .. } => DbObjectId::MaterializedView {
                schema: schema.clone(),
                name: name.clone(),
            },
        }
    }
}

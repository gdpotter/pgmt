//! SQL rendering for aggregate operations

use crate::catalog::aggregate::Aggregate;
use crate::catalog::id::DbObjectId;
use crate::diff::operations::{AggregateIdentifier, AggregateOperation};
use crate::render::{RenderedSql, SqlRenderer, object_reference};

impl SqlRenderer for AggregateOperation {
    fn to_sql(&self) -> Vec<RenderedSql> {
        match self {
            AggregateOperation::Create { aggregate } => {
                vec![render_create_aggregate(aggregate)]
            }
            AggregateOperation::Drop { identifier } => {
                vec![render_drop_aggregate(identifier)]
            }
        }
    }

    fn db_object_id(&self) -> DbObjectId {
        match self {
            AggregateOperation::Create { aggregate } => DbObjectId::Aggregate {
                schema: aggregate.schema.clone(),
                name: aggregate.name.clone(),
                arguments: aggregate.arguments.clone(),
            },
            AggregateOperation::Drop { identifier } => DbObjectId::Aggregate {
                schema: identifier.schema.clone(),
                name: identifier.name.clone(),
                arguments: identifier.arguments.clone(),
            },
        }
    }
}

fn render_create_aggregate(aggregate: &Aggregate) -> RenderedSql {
    let sql = format!("{};", aggregate.definition);
    RenderedSql::new(sql)
}

fn render_drop_aggregate(identifier: &AggregateIdentifier) -> RenderedSql {
    let id = DbObjectId::Aggregate {
        schema: identifier.schema.clone(),
        name: identifier.name.clone(),
        arguments: identifier.arguments.clone(),
    };
    RenderedSql::new(format!("DROP AGGREGATE {};", object_reference(&id)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::dependency::Dependency;
    use crate::render::Safety;

    fn create_test_aggregate() -> Aggregate {
        Aggregate {
            schema: "public".to_string(),
            name: "group_concat".to_string(),
            arguments: "text".to_string(),
            state_type: "text".to_string(),
            state_type_schema: "pg_catalog".to_string(),
            state_type_formatted: "text".to_string(),
            state_func: "group_concat_state".to_string(),
            state_func_schema: "public".to_string(),
            final_func: None,
            final_func_schema: None,
            combine_func: None,
            combine_func_schema: None,
            initial_value: Some("".to_string()),
            definition: "CREATE AGGREGATE public.group_concat(text) (\n    SFUNC = public.group_concat_state,\n    STYPE = text,\n    INITCOND = ''\n)".to_string(),
            comment: None,
            depends_on: vec![
                Dependency::on(DbObjectId::Schema {
                    name: "public".to_string(),
                }),
                Dependency::on(DbObjectId::Function {
                    schema: "public".to_string(),
                    name: "group_concat_state".to_string(),
                    arguments: "text, text".to_string(),
                }),
            ],
        }
    }

    #[test]
    fn test_render_create_aggregate() {
        let aggregate = create_test_aggregate();
        let rendered = render_create_aggregate(&aggregate);

        assert!(
            rendered
                .sql
                .contains("CREATE AGGREGATE public.group_concat")
        );
        assert!(rendered.sql.contains("SFUNC"));
        assert!(rendered.sql.contains("STYPE"));
        assert!(rendered.sql.ends_with(';'));
    }

    #[test]
    fn test_render_drop_aggregate() {
        let identifier = AggregateIdentifier::new(
            "public".to_string(),
            "group_concat".to_string(),
            "text".to_string(),
        );

        let rendered = render_drop_aggregate(&identifier);
        assert_eq!(
            rendered.sql,
            "DROP AGGREGATE \"public\".\"group_concat\"(text);"
        );
        assert_eq!(rendered.safety, Safety::Safe);
    }

    #[test]
    fn test_render_create_operation() {
        let aggregate = create_test_aggregate();
        let operation = AggregateOperation::Create {
            aggregate: Box::new(aggregate.clone()),
        };

        let rendered_list = operation.to_sql();
        assert_eq!(rendered_list.len(), 1);
        assert!(rendered_list[0].sql.contains("CREATE AGGREGATE"));
    }

    #[test]
    fn test_render_drop_operation() {
        let identifier = AggregateIdentifier::new(
            "public".to_string(),
            "group_concat".to_string(),
            "text".to_string(),
        );
        let operation = AggregateOperation::Drop { identifier };

        let rendered_list = operation.to_sql();
        assert_eq!(rendered_list.len(), 1);
        assert!(rendered_list[0].sql.contains("DROP AGGREGATE"));
    }
}

use pgmt::catalog::Catalog;
use pgmt::catalog::constraint::{Constraint, ConstraintType, Key};

pub fn primary_key<'a>(catalog: &'a Catalog, table: &str) -> Option<(&'a Constraint, &'a Key)> {
    catalog
        .constraints
        .iter()
        .find_map(|constraint| match &constraint.constraint_type {
            ConstraintType::PrimaryKey { key } if constraint.table_name == table => {
                Some((constraint, key))
            }
            _ => None,
        })
}

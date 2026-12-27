// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use arrow_schema::{Field as ArrowField, Schema as ArrowSchema};
use lance_core::Result;
use lance_core::datatypes::Schema;
use lance_file::version::ConcreteFileVersion;
use lance_table::format::Fragment;

use crate::Dataset;
use crate::dataset::fragment::FileFragment;
use crate::dataset::versions::check_field_conflict;

/// Validate candidate `add_columns` output field names against the current dataset schema.
pub(super) fn check_new_column_names(
    dataset: &Dataset,
    version: ConcreteFileVersion,
    output_schema: &ArrowSchema,
) -> Result<()> {
    Schema::try_from(output_schema)?.validate_writable()?;
    for field in &dataset.schema().fields {
        if let Ok(out_field) = output_schema.field_with_name(&field.name) {
            let ds_field = ArrowField::from(field);
            check_field_conflict(version, &ds_field, out_field)?;
        }
    }
    Ok(())
}

/// Compute the authoritative field-ID high-water mark for allocating new
/// field IDs on `dataset`.
///
/// When `resolved_fragments` is `Some`, it must be the complete live fragment
/// inventory for `dataset`; callers holding only a fragment subset must pass `None`.
pub async fn max_field_id_for_allocation(
    dataset: &Dataset,
    resolved_fragments: Option<&[FileFragment]>,
) -> Result<i32> {
    let owned_frags: Option<Vec<Fragment>> =
        resolved_fragments.map(|frags| frags.iter().map(|f| f.metadata().clone()).collect());
    dataset
        .table_view()
        .max_field_id_for_allocation(owned_frags.as_deref())
        .await
}

/// Precompute `(write_schema, final_schema)` for `add_columns` using an already
/// resolved authoritative `max_field_id`.
pub(super) fn precompute_add_columns_schemas(
    dataset: &Dataset,
    max_field_id: i32,
    output_schema: &ArrowSchema,
) -> Result<(Schema, Schema)> {
    let mut final_schema = dataset.schema().merge(output_schema)?;
    final_schema.try_set_field_id(Some(max_field_id))?;
    final_schema.validate()?;
    let write_schema = final_schema.project_by_schema(
        output_schema,
        lance_core::datatypes::OnMissing::Error,
        lance_core::datatypes::OnTypeMismatch::Error,
    )?;
    Ok((write_schema, final_schema))
}

#!/bin/bash
#
# Script to update golden files for tests
# Run from the project root directory: ./scripts/update-golden.sh
#
# Prerequisites:
#   - Go toolchain installed
#   - jq installed (for JSON formatting)
#
# Usage:
#   ./scripts/update-golden.sh
#

set -eo pipefail

if [[ "$1" == "-h" || "$1" == "--help" ]]; then
    echo "Usage: ./scripts/update-golden.sh"
    echo ""
    echo "Regenerates all golden files in testdata/golden/ by running"
    echo "parquet-tools commands and capturing their output."
    echo ""
    echo "Prerequisites:"
    echo "  - Go toolchain installed"
    echo "  - jq installed (for JSON formatting)"
    exit 0
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
GOLDEN_DIR="$PROJECT_ROOT/testdata/golden"
TESTDATA_DIR="$PROJECT_ROOT/testdata"

# Build the CLI first
echo "Building parquet-tools..."
cd "$PROJECT_ROOT"
mkdir -p "$PROJECT_ROOT/build"
go build -o "$PROJECT_ROOT/build/parquet-tools" .

PT="$PROJECT_ROOT/build/parquet-tools"

# Encryption keys for encrypted test files
ENC_FOOTER_KEY="MDEyMzQ1Njc4OTAxMjM0NQ=="
ENC_DOUBLE_KEY="MTIzNDU2Nzg5MDEyMzQ1MA=="
ENC_FLOAT_KEY="MTIzNDU2Nzg5MDEyMzQ1MQ=="
ENC_AAD_PREFIX="dGVzdGVy"

# Helper function to format JSON with jq
format_json() {
    jq '.' 2>/dev/null || cat
}

# Helper function to format JSONL with jq (each line separately, pretty printed)
format_jsonl() {
    while IFS= read -r line; do
        echo "$line" | jq '.' 2>/dev/null || echo "$line"
    done
}

# Helper function for static golden files that are source fixtures rather than
# command output. Listing them here keeps the coverage check complete.
require_static_golden() {
    if [[ ! -f "$1" ]]; then
        echo "Missing static golden fixture: $1" >&2
        exit 1
    fi
}

# Ensure every file in testdata/golden is either generated below or explicitly
# declared as a static fixture.
assert_all_golden_files_covered() {
    local existing_file
    local covered_file

    existing_file=$(mktemp)
    covered_file=$(mktemp)

    find "$GOLDEN_DIR" -type f -exec basename {} \; | sort > "$existing_file"
    grep -Eo '\$GOLDEN_DIR/[[:alnum:]_.-]+' "$0" | sed 's|.*GOLDEN_DIR/||' | sort -u > "$covered_file"

    if ! diff -u "$existing_file" "$covered_file"; then
        echo "Not all golden files are covered by scripts/update-golden.sh" >&2
        rm -f "$existing_file" "$covered_file"
        exit 1
    fi

    rm -f "$existing_file" "$covered_file"
}

echo "Updating golden files..."

# ============================================================================
# cat command golden files
# ============================================================================
echo "  cat command..."

# cat-good-json.json (corrupt-column-path.parquet and swapped-column-paths.parquet hold the same rows and share it)
$PT cat --format json "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/cat-good-json.json"

# cat-good-json-limit-2.json
$PT cat --format json --limit 2 "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/cat-good-json-limit-2.json"

# cat-good-json-skip-2.json
$PT cat --format json --skip 2 "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/cat-good-json-skip-2.json"

# cat-good-jsonl.jsonl (also what split and merge must write from corrupt-column-path.parquet and swapped-column-paths.parquet)
$PT cat --format jsonl "$TESTDATA_DIR/good.parquet" | format_jsonl > "$GOLDEN_DIR/cat-good-jsonl.jsonl"

# cat-good-csv.txt
$PT cat --format csv "$TESTDATA_DIR/good.parquet" > "$GOLDEN_DIR/cat-good-csv.txt"

# cat-good-csv-no-header.txt
$PT cat --format csv --no-header "$TESTDATA_DIR/good.parquet" > "$GOLDEN_DIR/cat-good-csv-no-header.txt"

# cat-good-tsv.txt
$PT cat --format tsv "$TESTDATA_DIR/good.parquet" > "$GOLDEN_DIR/cat-good-tsv.txt"

# cat-good-tsv-no-header.txt
$PT cat --format tsv --no-header "$TESTDATA_DIR/good.parquet" > "$GOLDEN_DIR/cat-good-tsv-no-header.txt"

# cat-all-types.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/all-types.parquet" | format_jsonl > "$GOLDEN_DIR/cat-all-types.jsonl"

# cat-geospatial-hex.jsonl
$PT cat --format jsonl --geo-format hex "$TESTDATA_DIR/geospatial.parquet" | format_jsonl > "$GOLDEN_DIR/cat-geospatial-hex.jsonl"

# cat-geospatial-base64.jsonl
$PT cat --format jsonl --geo-format base64 "$TESTDATA_DIR/geospatial.parquet" | format_jsonl > "$GOLDEN_DIR/cat-geospatial-base64.jsonl"

# cat-geospatial-geojson.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/geospatial.parquet" | format_jsonl > "$GOLDEN_DIR/cat-geospatial-geojson.jsonl"

# cat-geospatial-hybrid.jsonl
$PT cat --format jsonl --geo-format hybrid "$TESTDATA_DIR/geospatial.parquet" | format_jsonl > "$GOLDEN_DIR/cat-geospatial-hybrid.jsonl"

# cat-old-style-list.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/old-style-list.parquet" | format_jsonl > "$GOLDEN_DIR/cat-old-style-list.jsonl"

# cat-nested-array.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/nested-array.parquet" | format_jsonl > "$GOLDEN_DIR/cat-nested-array.jsonl"

# cat-list-map-layout.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/list-map-layout.parquet" | format_jsonl > "$GOLDEN_DIR/cat-list-map-layout.jsonl"

# cat-map-key-types.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/map-key-types.parquet" | format_jsonl > "$GOLDEN_DIR/cat-map-key-types.jsonl"

# cat-struct-map-keys.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/struct-map-keys.parquet" | format_jsonl > "$GOLDEN_DIR/cat-struct-map-keys.jsonl"

# cat-struct-map-keys-raw.jsonl
$PT cat --format jsonl --value-mode raw "$TESTDATA_DIR/struct-map-keys.parquet" | format_jsonl > "$GOLDEN_DIR/cat-struct-map-keys-raw.jsonl"

# cat-row-group.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/row-group.parquet" | format_jsonl > "$GOLDEN_DIR/cat-row-group.jsonl"

# cat-row-group-skip-3.jsonl
$PT cat --format jsonl --skip 3 --limit 1 "$TESTDATA_DIR/row-group.parquet" | format_jsonl > "$GOLDEN_DIR/cat-row-group-skip-3.jsonl"

# cat-row-group-skip-18.jsonl
$PT cat --format jsonl --skip 18 --limit 1 "$TESTDATA_DIR/row-group.parquet" | format_jsonl > "$GOLDEN_DIR/cat-row-group-skip-18.jsonl"

# cat-dict-page.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/dict-page.parquet" | format_jsonl > "$GOLDEN_DIR/cat-dict-page.jsonl"

# cat-high-compression.jsonl
$PT cat --format jsonl --limit 1 "$TESTDATA_DIR/high-compression.parquet" | format_jsonl > "$GOLDEN_DIR/cat-high-compression.jsonl"

# cat-high-compression-skip-1999998.jsonl
$PT cat --format jsonl --skip 1999998 "$TESTDATA_DIR/high-compression.parquet" | format_jsonl > "$GOLDEN_DIR/cat-high-compression-skip-1999998.jsonl"

# cat-high-compression-skip-1020-limit-10.jsonl
$PT cat --format jsonl --skip 1020 --limit 10 --read-page-size 3 "$TESTDATA_DIR/high-compression.parquet" | format_jsonl > "$GOLDEN_DIR/cat-high-compression-skip-1020-limit-10.jsonl"

# cat-large-decompressed-page.jsonl
$PT cat --format jsonl --limit 1 --max-decompressed-size 536870912 "$TESTDATA_DIR/large-decompressed-page.parquet" | format_jsonl > "$GOLDEN_DIR/cat-large-decompressed-page.jsonl"

# cat-unknown-type.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/unknown-type.parquet" | format_jsonl > "$GOLDEN_DIR/cat-unknown-type.jsonl"

# cat-unknown-type-raw.jsonl
$PT cat --format jsonl --raw-unknown "$TESTDATA_DIR/unknown-type.parquet" | format_jsonl > "$GOLDEN_DIR/cat-unknown-type-raw.jsonl"

# cat-repeated-root.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/repeated-root.parquet" | format_jsonl > "$GOLDEN_DIR/cat-repeated-root.jsonl"

# cat-nan.json
$PT cat --format json "$TESTDATA_DIR/nan.parquet" | format_json > "$GOLDEN_DIR/cat-nan.json"

# cat-nan-csv.txt
$PT cat --format csv "$TESTDATA_DIR/nan.parquet" > "$GOLDEN_DIR/cat-nan-csv.txt"

# cat-non-finite.json
$PT cat --format json "$TESTDATA_DIR/non-finite.parquet" | format_json > "$GOLDEN_DIR/cat-non-finite.json"

# cat-non-finite.jsonl
$PT cat --format jsonl "$TESTDATA_DIR/non-finite.parquet" | format_jsonl > "$GOLDEN_DIR/cat-non-finite.jsonl"

# cat-mismatched-annotations.json
$PT cat --format json "$TESTDATA_DIR/mismatched-annotations.parquet" | format_json > "$GOLDEN_DIR/cat-mismatched-annotations.json"

# cat-case-colliding-columns.json (also what split, merge, transcode and retype must write from it)
$PT cat --format json "$TESTDATA_DIR/case-colliding-columns.parquet" | format_json > "$GOLDEN_DIR/cat-case-colliding-columns.json"

# cat-variant-layouts.json (also what split, merge, transcode and import must write from it)
$PT cat --format json "$TESTDATA_DIR/variant-layouts.parquet" | format_json > "$GOLDEN_DIR/cat-variant-layouts.json"

# cat-legacy-time-types.json (also what split, merge, transcode and retype must write from it)
$PT cat --format json "$TESTDATA_DIR/legacy-time-types.parquet" | format_json > "$GOLDEN_DIR/cat-legacy-time-types.json"

# cat-zero-column.json
$PT cat --format json --skip 1 "$TESTDATA_DIR/zero-column.parquet" | format_json > "$GOLDEN_DIR/cat-zero-column.json"

# empty-json.txt
$PT cat --format json "$TESTDATA_DIR/empty.parquet" > "$GOLDEN_DIR/empty-json.txt"

# ============================================================================
# schema command golden files
# ============================================================================
echo "  schema command..."

# schema-all-types-raw.json
$PT schema --format raw "$TESTDATA_DIR/all-types.parquet" | format_json > "$GOLDEN_DIR/schema-all-types-raw.json"

# schema-all-types-json.json
$PT schema --format json "$TESTDATA_DIR/all-types.parquet" | format_json > "$GOLDEN_DIR/schema-all-types-json.json"

# schema-case-colliding-columns-json.json
$PT schema --format json "$TESTDATA_DIR/case-colliding-columns.parquet" | format_json > "$GOLDEN_DIR/schema-case-colliding-columns-json.json"

# schema-case-colliding-columns-go.txt
$PT schema --format go "$TESTDATA_DIR/case-colliding-columns.parquet" > "$GOLDEN_DIR/schema-case-colliding-columns-go.txt"

# schema-variant-layouts-go.txt
$PT schema --format go "$TESTDATA_DIR/variant-layouts.parquet" > "$GOLDEN_DIR/schema-variant-layouts-go.txt"

# schema-all-types-go.txt
$PT schema --format go "$TESTDATA_DIR/all-types.parquet" > "$GOLDEN_DIR/schema-all-types-go.txt"

# schema-parquet-1481-raw.json
$PT schema --format raw "$TESTDATA_DIR/PARQUET-1481.parquet" | format_json > "$GOLDEN_DIR/schema-parquet-1481-raw.json"

# schema-arrow-rs-gh-6229-json.json
$PT schema --format json "$TESTDATA_DIR/ARROW-RS-GH-6229-LEVELS.parquet" | format_json > "$GOLDEN_DIR/schema-arrow-rs-gh-6229-json.json"

# schema-parquet-1481-json.json
$PT schema --format json "$TESTDATA_DIR/PARQUET-1481.parquet" | format_json > "$GOLDEN_DIR/schema-parquet-1481-json.json"

# schema-zero-column-json.json
$PT schema --format json "$TESTDATA_DIR/zero-column.parquet" | format_json > "$GOLDEN_DIR/schema-zero-column-json.json"

# schema-zero-column-go.txt
$PT schema --format go "$TESTDATA_DIR/zero-column.parquet" > "$GOLDEN_DIR/schema-zero-column-go.txt"

# schema-csv-good.txt
$PT schema --format csv "$TESTDATA_DIR/csv-good.parquet" > "$GOLDEN_DIR/schema-csv-good.txt"

# schema-map-composite-value-raw.json
$PT schema --format raw "$TESTDATA_DIR/map-composite-value.parquet" | format_json > "$GOLDEN_DIR/schema-map-composite-value-raw.json"

# schema-map-composite-value-json.json
$PT schema --format json "$TESTDATA_DIR/map-composite-value.parquet" | format_json > "$GOLDEN_DIR/schema-map-composite-value-json.json"

# schema-map-value-map-json.json
$PT schema --format json "$TESTDATA_DIR/map-value-map.parquet" | format_json > "$GOLDEN_DIR/schema-map-value-map-json.json"

# schema-list-map-layout-json.json
$PT schema --format json "$TESTDATA_DIR/list-map-layout.parquet" | format_json > "$GOLDEN_DIR/schema-list-map-layout-json.json"

# schema-map-key-types-json.json
$PT schema --format json "$TESTDATA_DIR/map-key-types.parquet" | format_json > "$GOLDEN_DIR/schema-map-key-types-json.json"

# schema-repeated-root-go.txt
$PT schema --format go "$TESTDATA_DIR/repeated-root.parquet" > "$GOLDEN_DIR/schema-repeated-root-go.txt"

# schema-list-map-layout-go.txt
$PT schema --format go "$TESTDATA_DIR/list-map-layout.parquet" > "$GOLDEN_DIR/schema-list-map-layout-go.txt"

# schema-pargo-prefix-flat-go.txt
$PT schema --format go "$TESTDATA_DIR/pargo-prefix-flat.parquet" > "$GOLDEN_DIR/schema-pargo-prefix-flat-go.txt"

# schema-pargo-prefix-nested-go.txt
$PT schema --format go "$TESTDATA_DIR/pargo-prefix-nested.parquet" > "$GOLDEN_DIR/schema-pargo-prefix-nested-go.txt"

# schema-geospatial-go.txt
$PT schema --format go "$TESTDATA_DIR/geospatial.parquet" > "$GOLDEN_DIR/schema-geospatial-go.txt"

# schema-geospatial-json.json
$PT schema --format json "$TESTDATA_DIR/geospatial.parquet" | format_json > "$GOLDEN_DIR/schema-geospatial-json.json"

# schema-geospatial-raw.json
$PT schema --format raw "$TESTDATA_DIR/geospatial.parquet" | format_json > "$GOLDEN_DIR/schema-geospatial-raw.json"

# schema-good-go-camel-case.txt
$PT schema --format go --camel-case "$TESTDATA_DIR/good.parquet" > "$GOLDEN_DIR/schema-good-go-camel-case.txt"

# schema-gostruct-list-go.txt
$PT schema --format go "$TESTDATA_DIR/gostruct-list.parquet" > "$GOLDEN_DIR/schema-gostruct-list-go.txt"

# schema-unknown-type-raw.json
$PT schema --format raw "$TESTDATA_DIR/unknown-type.parquet" | format_json > "$GOLDEN_DIR/schema-unknown-type-raw.json"

# schema-unknown-type-json.json
$PT schema --format json "$TESTDATA_DIR/unknown-type.parquet" | format_json > "$GOLDEN_DIR/schema-unknown-type-json.json"

# schema-unknown-type-go.txt
$PT schema --format go "$TESTDATA_DIR/unknown-type.parquet" > "$GOLDEN_DIR/schema-unknown-type-go.txt"

# schema-bloom-filter-raw.json
$PT schema --format raw "$TESTDATA_DIR/bloom-filter.parquet" | format_json > "$GOLDEN_DIR/schema-bloom-filter-raw.json"

# schema-bloom-filter-json.json
$PT schema --format json "$TESTDATA_DIR/bloom-filter.parquet" | format_json > "$GOLDEN_DIR/schema-bloom-filter-json.json"

# schema-bloom-filter-go.txt
$PT schema --format go "$TESTDATA_DIR/bloom-filter.parquet" > "$GOLDEN_DIR/schema-bloom-filter-go.txt"

# schema-encrypted-bloom-filter-json.json, no column key: the encrypted column
# keeps bloomfilter but loses bloomfiltersize
$PT schema --format json "$TESTDATA_DIR/encrypted-bloom-filter.parquet" | format_json > "$GOLDEN_DIR/schema-encrypted-bloom-filter-json.json"

# schema-encrypted-bloom-filter-footer-key-json.json, footer key only: the
# footer-key column is sized, the column-key one is not
$PT schema --format json --footer-key "$ENC_FOOTER_KEY" "$TESTDATA_DIR/encrypted-bloom-filter.parquet" | format_json > "$GOLDEN_DIR/schema-encrypted-bloom-filter-footer-key-json.json"

# schema-encrypted-bloom-filter-keyed-json.json, every key: nothing degrades
$PT schema --format json --footer-key "$ENC_FOOTER_KEY" --column-key "ID=$ENC_DOUBLE_KEY" "$TESTDATA_DIR/encrypted-bloom-filter.parquet" | format_json > "$GOLDEN_DIR/schema-encrypted-bloom-filter-keyed-json.json"

# schema-good-skip-page-encoding-raw.json
$PT schema --format raw --skip-page-encoding "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/schema-good-skip-page-encoding-raw.json"

# schema-good-skip-page-encoding.json
$PT schema --format json --skip-page-encoding "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/schema-good-skip-page-encoding.json"

# schema-good-skip-page-encoding-go.txt
$PT schema --format go --skip-page-encoding "$TESTDATA_DIR/good.parquet" > "$GOLDEN_DIR/schema-good-skip-page-encoding-go.txt"

# schema-enc-columns-json.json - schema from plaintext-signed footer without keys
$PT schema --format json "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/schema-enc-columns-json.json"

# schema-list-variants-* files are manually maintained source fixtures used to
# test JSON schema parsing for list encodings that are not backed by a parquet
# file in testdata.
require_static_golden "$GOLDEN_DIR/schema-list-variants-raw.json"
require_static_golden "$GOLDEN_DIR/schema-list-variants-json.json"
require_static_golden "$GOLDEN_DIR/schema-list-variants-go.txt"

# ============================================================================
# meta command golden files
# ============================================================================
echo "  meta command..."

# meta-good-raw.json
$PT meta "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/meta-good-raw.json"

# meta-nil-statistics-raw.json
$PT meta "$TESTDATA_DIR/nil-statistics.parquet" | format_json > "$GOLDEN_DIR/meta-nil-statistics-raw.json"

# meta-sorting-col-raw.json
$PT meta "$TESTDATA_DIR/sorting-col.parquet" | format_json > "$GOLDEN_DIR/meta-sorting-col-raw.json"

# meta-all-types-raw.json
$PT meta "$TESTDATA_DIR/all-types.parquet" | format_json > "$GOLDEN_DIR/meta-all-types-raw.json"

# meta-corrupt-column-path-raw.json (swapped-column-paths.parquet shares it)
$PT meta "$TESTDATA_DIR/corrupt-column-path.parquet" | format_json > "$GOLDEN_DIR/meta-corrupt-column-path-raw.json"

# meta-case-colliding-columns-raw.json
$PT meta "$TESTDATA_DIR/case-colliding-columns.parquet" | format_json > "$GOLDEN_DIR/meta-case-colliding-columns-raw.json"

# meta-geospatial-raw.json
$PT meta "$TESTDATA_DIR/geospatial.parquet" | format_json > "$GOLDEN_DIR/meta-geospatial-raw.json"

# meta-row-group-raw.json
$PT meta "$TESTDATA_DIR/row-group.parquet" | format_json > "$GOLDEN_DIR/meta-row-group-raw.json"

# meta-bloom-filter-raw.json
$PT meta "$TESTDATA_DIR/bloom-filter.parquet" | format_json > "$GOLDEN_DIR/meta-bloom-filter-raw.json"

# meta-enc-columns-raw.json
$PT meta --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/meta-enc-columns-raw.json"

# meta-enc-footer-raw.json
$PT meta --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" "$TESTDATA_DIR/encrypted-footer.parquet" | format_json > "$GOLDEN_DIR/meta-enc-footer-raw.json"

# meta-enc-uniform-raw.json
$PT meta --footer-key "$ENC_FOOTER_KEY" "$TESTDATA_DIR/uniform-encryption.parquet" | format_json > "$GOLDEN_DIR/meta-enc-uniform-raw.json"

# meta-enc-no-key-footer-raw.json
$PT meta --show-key-metadata "$TESTDATA_DIR/encrypted-footer.parquet" | format_json > "$GOLDEN_DIR/meta-enc-no-key-footer-raw.json"

# meta-enc-no-key-columns-raw.json
$PT meta --show-key-metadata "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/meta-enc-no-key-columns-raw.json"

# meta-enc-no-key-uniform-raw.json
$PT meta --show-key-metadata "$TESTDATA_DIR/uniform-encryption.parquet" | format_json > "$GOLDEN_DIR/meta-enc-no-key-uniform-raw.json"

# meta-enc-no-key-aad-raw.json
$PT meta --show-key-metadata "$TESTDATA_DIR/encrypted-aad.parquet" | format_json > "$GOLDEN_DIR/meta-enc-no-key-aad-raw.json"

# meta-enc-aad-raw.json
$PT meta --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" --aad-prefix "$ENC_AAD_PREFIX" "$TESTDATA_DIR/encrypted-aad.parquet" | format_json > "$GOLDEN_DIR/meta-enc-aad-raw.json"

# meta-parquet-1481-raw.json
$PT meta "$TESTDATA_DIR/PARQUET-1481.parquet" | format_json > "$GOLDEN_DIR/meta-parquet-1481-raw.json"

# meta-nan-raw.json
$PT meta "$TESTDATA_DIR/nan.parquet" | format_json > "$GOLDEN_DIR/meta-nan-raw.json"

# meta-non-finite-raw.json
$PT meta "$TESTDATA_DIR/non-finite.parquet" | format_json > "$GOLDEN_DIR/meta-non-finite-raw.json"

# meta-enc-columns-footer-only.json - mixed plaintext/encrypted columns with footer key only
$PT meta --footer-key "$ENC_FOOTER_KEY" "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/meta-enc-columns-footer-only.json"

# ============================================================================
# inspect command golden files
# ============================================================================
echo "  inspect command..."

# inspect-good-file.json
$PT inspect "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/inspect-good-file.json"

# inspect-enc-columns-file.json
$PT inspect --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-columns-file.json"

# inspect-enc-footer-file.json
$PT inspect --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" "$TESTDATA_DIR/encrypted-footer.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-footer-file.json"

# inspect-enc-uniform-file.json
$PT inspect --footer-key "$ENC_FOOTER_KEY" "$TESTDATA_DIR/uniform-encryption.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-uniform-file.json"

# inspect-enc-columns-rg0.json
$PT inspect --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" --row-group 0 "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-columns-rg0.json"

# inspect-enc-uniform-rg0.json
$PT inspect --footer-key "$ENC_FOOTER_KEY" --row-group 0 "$TESTDATA_DIR/uniform-encryption.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-uniform-rg0.json"

# inspect-enc-columns-no-keys-rg0.json - row-group inspection without keys (encrypted columns lose stats)
$PT inspect --row-group 0 "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-columns-no-keys-rg0.json"

# inspect-enc-columns-rg0-cc4.json - encrypted column chunk page inspection (float_field)
$PT inspect --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" --row-group 0 --column-chunk 4 "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-columns-rg0-cc4.json"

# inspect-enc-uniform-rg0-cc0.json - uniform-encrypted column chunk page inspection (boolean_field)
$PT inspect --footer-key "$ENC_FOOTER_KEY" --row-group 0 --column-chunk 0 "$TESTDATA_DIR/uniform-encryption.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-uniform-rg0-cc0.json"

# inspect-dict-page-file.json
$PT inspect "$TESTDATA_DIR/dict-page.parquet" | format_json > "$GOLDEN_DIR/inspect-dict-page-file.json"

# inspect-row-group-file.json
$PT inspect "$TESTDATA_DIR/row-group.parquet" | format_json > "$GOLDEN_DIR/inspect-row-group-file.json"

# inspect-parquet-1481-file.json
$PT inspect "$TESTDATA_DIR/PARQUET-1481.parquet" | format_json > "$GOLDEN_DIR/inspect-parquet-1481-file.json"

# inspect-parquet-1481-rg0-cc0.json
$PT inspect --row-group 0 --column-chunk 0 "$TESTDATA_DIR/PARQUET-1481.parquet" | format_json > "$GOLDEN_DIR/inspect-parquet-1481-rg0-cc0.json"

# inspect-good-rg0.json
$PT inspect --row-group 0 "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/inspect-good-rg0.json"

# inspect-row-group-rg0.json
$PT inspect --row-group 0 "$TESTDATA_DIR/row-group.parquet" | format_json > "$GOLDEN_DIR/inspect-row-group-rg0.json"

# inspect-row-group-rg1.json
$PT inspect --row-group 1 "$TESTDATA_DIR/row-group.parquet" | format_json > "$GOLDEN_DIR/inspect-row-group-rg1.json"

# inspect-geospatial-rg0.json
$PT inspect --row-group 0 "$TESTDATA_DIR/geospatial.parquet" | format_json > "$GOLDEN_DIR/inspect-geospatial-rg0.json"

# inspect-nil-statistics-rg0.json
$PT inspect --row-group 0 "$TESTDATA_DIR/nil-statistics.parquet" | format_json > "$GOLDEN_DIR/inspect-nil-statistics-rg0.json"

# inspect-all-types-rg0.json
$PT inspect --row-group 0 "$TESTDATA_DIR/all-types.parquet" | format_json > "$GOLDEN_DIR/inspect-all-types-rg0.json"

# inspect-bloom-filter-rg0.json
$PT inspect --row-group 0 "$TESTDATA_DIR/bloom-filter.parquet" | format_json > "$GOLDEN_DIR/inspect-bloom-filter-rg0.json"

# inspect-bloom-filter-file.json
$PT inspect "$TESTDATA_DIR/bloom-filter.parquet" | format_json > "$GOLDEN_DIR/inspect-bloom-filter-file.json"

# inspect-good-rg0-cc0.json
$PT inspect --row-group 0 --column-chunk 0 "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/inspect-good-rg0-cc0.json"

# inspect-large-decompressed-page-rg0-cc0.json
$PT inspect --row-group 0 --column-chunk 0 "$TESTDATA_DIR/large-decompressed-page.parquet" | format_json > "$GOLDEN_DIR/inspect-large-decompressed-page-rg0-cc0.json"

# inspect-dict-page-rg0-cc0.json
$PT inspect --row-group 0 --column-chunk 0 "$TESTDATA_DIR/dict-page.parquet" | format_json > "$GOLDEN_DIR/inspect-dict-page-rg0-cc0.json"

# inspect-all-types-rg0-cc39.json
$PT inspect --row-group 0 --column-chunk 39 "$TESTDATA_DIR/all-types.parquet" | format_json > "$GOLDEN_DIR/inspect-all-types-rg0-cc39.json"

# inspect-bloom-filter-rg0-cc0.json
$PT inspect --row-group 0 --column-chunk 0 "$TESTDATA_DIR/bloom-filter.parquet" | format_json > "$GOLDEN_DIR/inspect-bloom-filter-rg0-cc0.json"

# inspect-good-rg0-cc0-pg0.json
$PT inspect --row-group 0 --column-chunk 0 --page 0 "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/inspect-good-rg0-cc0-pg0.json"

# inspect-dict-page-rg0-cc0-pg0.json
$PT inspect --row-group 0 --column-chunk 0 --page 0 "$TESTDATA_DIR/dict-page.parquet" | format_json > "$GOLDEN_DIR/inspect-dict-page-rg0-cc0-pg0.json"

# inspect-dict-page-rg0-cc0-pg1.json
$PT inspect --row-group 0 --column-chunk 0 --page 1 "$TESTDATA_DIR/dict-page.parquet" | format_json > "$GOLDEN_DIR/inspect-dict-page-rg0-cc0-pg1.json"

# inspect-row-group-rg1-cc0-pg0.json
$PT inspect --row-group 1 --column-chunk 0 --page 0 "$TESTDATA_DIR/row-group.parquet" | format_json > "$GOLDEN_DIR/inspect-row-group-rg1-cc0-pg0.json"

# inspect-column-paths-rg1-cc1-pg0.json (swapped-column-paths.parquet shares it)
$PT inspect --row-group 1 --column-chunk 1 --page 0 "$TESTDATA_DIR/corrupt-column-path.parquet" | format_json > "$GOLDEN_DIR/inspect-column-paths-rg1-cc1-pg0.json"

# inspect-data-page-v2-rg0-cc0-pg0.json
$PT inspect --row-group 0 --column-chunk 0 --page 0 "$TESTDATA_DIR/data-page-v2.parquet" | format_json > "$GOLDEN_DIR/inspect-data-page-v2-rg0-cc0-pg0.json"

# inspect-good-rg0-cc0-pg1.json
$PT inspect --row-group 0 --column-chunk 0 --page 1 "$TESTDATA_DIR/good.parquet" | format_json > "$GOLDEN_DIR/inspect-good-rg0-cc0-pg1.json"

# inspect-row-group-rg0-cc0-pg5.json
$PT inspect --row-group 0 --column-chunk 0 --page 5 "$TESTDATA_DIR/row-group.parquet" | format_json > "$GOLDEN_DIR/inspect-row-group-rg0-cc0-pg5.json"

$PT inspect --row-group 0 --column-chunk 2047 --page 0 "$TESTDATA_DIR/ultra-wide.parquet" | format_json > "$GOLDEN_DIR/inspect-ultra-wide-rg0-cc2047-pg0.json"

# inspect-crc32-rg0-cc0-pg0
$PT inspect --row-group 0 --column-chunk 0 --page 0 "$TESTDATA_DIR/crc32.parquet" | format_json > "$GOLDEN_DIR/inspect-crc32-rg0-cc0-pg0.json"

# inspect-enc-columns-rg0-cc4-pg1.json - data page values of a column-key encrypted column
$PT inspect --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" --row-group 0 --column-chunk 4 --page 1 "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-columns-rg0-cc4-pg1.json"

# inspect-enc-uniform-rg0-cc0-pg0.json - data page values of a footer-key encrypted column
$PT inspect --footer-key "$ENC_FOOTER_KEY" --row-group 0 --column-chunk 0 --page 0 "$TESTDATA_DIR/uniform-encryption.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-uniform-rg0-cc0-pg0.json"

# inspect-enc-columns-rg0-cc4-pg0.json - dictionary page values of a column-key encrypted column
$PT inspect --footer-key "$ENC_FOOTER_KEY" --column-key "double_field=$ENC_DOUBLE_KEY" --column-key "float_field=$ENC_FLOAT_KEY" --row-group 0 --column-chunk 4 --page 0 "$TESTDATA_DIR/encrypted-columns.parquet" | format_json > "$GOLDEN_DIR/inspect-enc-columns-rg0-cc4-pg0.json"

# inspect-repeated-row-group-rg1-cc1.json
$PT inspect --row-group 1 --column-chunk 1 "$TESTDATA_DIR/repeated-row-group.parquet" | format_json > "$GOLDEN_DIR/inspect-repeated-row-group-rg1-cc1.json"

# inspect-non-finite-rg0.json
$PT inspect --row-group 0 "$TESTDATA_DIR/non-finite.parquet" | format_json > "$GOLDEN_DIR/inspect-non-finite-rg0.json"

# inspect-non-finite-rg0-cc3.json
$PT inspect --row-group 0 --column-chunk 3 "$TESTDATA_DIR/non-finite.parquet" | format_json > "$GOLDEN_DIR/inspect-non-finite-rg0-cc3.json"

# inspect-non-finite-rg0-cc0-pg0.json
$PT inspect --row-group 0 --column-chunk 0 --page 0 "$TESTDATA_DIR/non-finite.parquet" | format_json > "$GOLDEN_DIR/inspect-non-finite-rg0-cc0-pg0.json"

# inspect-repeated-row-group-rg1-cc1-pg1.json - page spanning two rows of a repeated column
$PT inspect --row-group 1 --column-chunk 1 --page 1 "$TESTDATA_DIR/repeated-row-group.parquet" | format_json > "$GOLDEN_DIR/inspect-repeated-row-group-rg1-cc1-pg1.json"

# inspect-repeated-row-group-rg2-cc1-pg0.json
$PT inspect --row-group 2 --column-chunk 1 --page 0 "$TESTDATA_DIR/repeated-row-group.parquet" | format_json > "$GOLDEN_DIR/inspect-repeated-row-group-rg2-cc1-pg0.json"

# inspect-unknown-type-rg0.json
$PT inspect --row-group 0 "$TESTDATA_DIR/unknown-type.parquet" | format_json > "$GOLDEN_DIR/inspect-unknown-type-rg0.json"

# inspect-unknown-type-rg0-cc1.json
$PT inspect --row-group 0 --column-chunk 1 "$TESTDATA_DIR/unknown-type.parquet" | format_json > "$GOLDEN_DIR/inspect-unknown-type-rg0-cc1.json"

# inspect-unknown-type-rg0-cc1-pg2.json
$PT inspect --row-group 0 --column-chunk 1 --page 2 "$TESTDATA_DIR/unknown-type.parquet" | format_json > "$GOLDEN_DIR/inspect-unknown-type-rg0-cc1-pg2.json"

# ============================================================================
# split/merge command golden files (these use cat to verify output)
# ============================================================================
echo "  split/merge commands..."

# These are generated by running split/merge and then cat on the result
# For now, we regenerate them using a temporary directory

TEMP_DIR=$(mktemp -d)
trap "rm -rf $TEMP_DIR" EXIT

# split-optional-fields-json.json
$PT split --file-count 1 --name-format "$TEMP_DIR/split-%d.parquet" "$TESTDATA_DIR/optional-fields.parquet"
$PT cat --format json "$TEMP_DIR/split-0.parquet" | format_json > "$GOLDEN_DIR/split-optional-fields-json.json"
rm -f "$TEMP_DIR"/*.parquet

# merge-optional-fields-json.json
$PT merge "$TEMP_DIR/merged.parquet" --source "$TESTDATA_DIR/optional-fields.parquet" --source "$TESTDATA_DIR/optional-fields.parquet"
$PT cat --format json "$TEMP_DIR/merged.parquet" | format_json > "$GOLDEN_DIR/merge-optional-fields-json.json"
rm -f "$TEMP_DIR"/*.parquet

# ============================================================================
# retype command golden files
# ============================================================================
echo "  retype command..."

# Temporary file for retype output
RETYPE_OUTPUT="$TEMP_DIR/retype-output.parquet"

# retype-schema.json (no retype, original schema)
$PT retype --source "$TESTDATA_DIR/retype.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-schema.json"

# retype-data.json (no retype, original data)
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-data.json"
rm -f "$RETYPE_OUTPUT"

# retype-schema-column-paths.json (no retype; swapped-column-paths.parquet shares it, and both share cat-good-json.json for data)
$PT retype --source "$TESTDATA_DIR/corrupt-column-path.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-schema-column-paths.json"
rm -f "$RETYPE_OUTPUT"

# retype-schema-legacy-time-types.json (no retype; data shares cat-legacy-time-types.json)
$PT retype --source "$TESTDATA_DIR/legacy-time-types.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-schema-legacy-time-types.json"
rm -f "$RETYPE_OUTPUT"

# retype-schema-int96-to-timestamp.json and retype-data-int96-to-timestamp.json
$PT retype --int96-to-timestamp --source "$TESTDATA_DIR/retype.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-schema-int96-to-timestamp.json"
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-data-int96-to-timestamp.json"
rm -f "$RETYPE_OUTPUT"

# retype-schema-bson-to-string.json and retype-data-bson-to-string.json
$PT retype --bson-to-string --source "$TESTDATA_DIR/retype.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-schema-bson-to-string.json"
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-data-bson-to-string.json"
rm -f "$RETYPE_OUTPUT"

# retype-schema-float16-to-float32.json and retype-data-float16-to-float32.json
$PT retype --float16-to-float32 --source "$TESTDATA_DIR/retype.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-schema-float16-to-float32.json"
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-data-float16-to-float32.json"
rm -f "$RETYPE_OUTPUT"

# retype-schema-json-to-string.json
$PT retype --json-to-string --source "$TESTDATA_DIR/retype.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-schema-json-to-string.json"
rm -f "$RETYPE_OUTPUT"

# retype-all-types-variant-to-string-schema.json and retype-all-types-variant-to-string-data.json
$PT retype --variant-to-string --source "$TESTDATA_DIR/all-types.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-all-types-variant-to-string-schema.json"
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-all-types-variant-to-string-data.json"
rm -f "$RETYPE_OUTPUT"

# retype-variant-layouts-variant-to-string-schema.json and retype-variant-layouts-variant-to-string-data.json
$PT retype --variant-to-string --source "$TESTDATA_DIR/variant-layouts.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-variant-layouts-variant-to-string-schema.json"
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-variant-layouts-variant-to-string-data.json"
rm -f "$RETYPE_OUTPUT"

# retype-all-types-uuid-to-string-schema.json and retype-all-types-uuid-to-string-data.json
$PT retype --uuid-to-string --source "$TESTDATA_DIR/all-types.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-all-types-uuid-to-string-schema.json"
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-all-types-uuid-to-string-data.json"
rm -f "$RETYPE_OUTPUT"

# retype-all-types-repeated-to-list-schema.json and retype-all-types-repeated-to-list-data.json
$PT retype --repeated-to-list --source "$TESTDATA_DIR/all-types.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-all-types-repeated-to-list-schema.json"
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-all-types-repeated-to-list-data.json"
rm -f "$RETYPE_OUTPUT"

# retype-non-finite-repeated-to-list-schema.json and retype-non-finite-repeated-to-list-data.json
$PT retype --repeated-to-list --source "$TESTDATA_DIR/non-finite.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-non-finite-repeated-to-list-schema.json"
$PT cat --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-non-finite-repeated-to-list-data.json"
rm -f "$RETYPE_OUTPUT"

# retype-geospatial-geo-to-binary-schema.json and retype-geospatial-geo-to-binary-data.json
$PT retype --geo-to-binary --source "$TESTDATA_DIR/geospatial.parquet" "$RETYPE_OUTPUT"
$PT schema --format json "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-geospatial-geo-to-binary-schema.json"
# use --geo-format hex to avoid json output trying to decode WKB as utf8 string if we just use plain json output for byte array
$PT cat --format json --geo-format hex "$RETYPE_OUTPUT" | format_json > "$GOLDEN_DIR/retype-geospatial-geo-to-binary-data.json"
rm -f "$RETYPE_OUTPUT"

# ============================================================================
# int96-nil-min-max.json (special case from int96 test)
# ============================================================================
echo "  special cases..."

# int96-nil-min-max.json - meta output for int96 file
$PT meta "$TESTDATA_DIR/int96-nil-min-max.parquet" | format_json > "$GOLDEN_DIR/int96-nil-min-max.json"

assert_all_golden_files_covered

echo "Done! Golden files updated in $GOLDEN_DIR"

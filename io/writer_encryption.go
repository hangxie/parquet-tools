package io

import (
	"fmt"
	"sort"
	"strings"

	"github.com/parquet-tools/parquet-go"
)

const (
	writerEncryptionAlgorithmAESGCMV1    = "AES-GCM-V1"
	writerEncryptionAlgorithmAESGCMCTRV1 = "AES-GCM-CTR-V1"
)

func writerEncryptionRequested(option WriteOption) bool {
	// --encryption-algorithm only selects an algorithm once encryption is
	// enabled by the writer key flags; it does not request encryption by itself.
	return option.WriterFooterKey != nil || len(option.WriterColumnKeys) > 0 || option.PlaintextFooter || option.EncryptAllColumns ||
		option.WriterAADPrefix != nil || option.WriterSupplyAADPrefix
}

func applyWriterKeyFile(kf keyFileSchema, opt *WriteOption) {
	if opt.WriterFooterKey == nil && kf.FooterKey != "" {
		opt.WriterFooterKey = &kf.FooterKey
	}
	if opt.WriterAADPrefix == nil && kf.AADPrefix != "" {
		opt.WriterAADPrefix = &kf.AADPrefix
	}
	existing := make(map[string]struct{}, len(opt.WriterColumnKeys))
	for _, ck := range opt.WriterColumnKeys {
		if path, _, found := strings.Cut(ck, "="); found && path != "" {
			existing[NormalizeFieldPath(path, opt.FieldDelimiter)] = struct{}{}
		}
	}
	paths := make([]string, 0, len(kf.ColumnKeys))
	for p := range kf.ColumnKeys {
		paths = append(paths, p)
	}
	sort.Strings(paths)
	for _, p := range paths {
		if _, ok := existing[NormalizeFieldPath(p, opt.FieldDelimiter)]; !ok {
			opt.WriterColumnKeys = append(opt.WriterColumnKeys, p+"="+kf.ColumnKeys[p])
		}
	}
}

func applyWriterKeyFileOption(option WriteOption) (WriteOption, error) {
	if err := applyWriteKeyEnv(&option); err != nil {
		return option, err
	}
	if option.WriterKeyFile == nil {
		return option, nil
	}
	kf, err := parseKeyFile(*option.WriterKeyFile)
	if err != nil {
		return option, err
	}
	applyWriterKeyFile(kf, &option)
	return option, nil
}

// writerColumnKey is one parsed --writer-column-key directive. Path is the
// user-supplied path verbatim (used in error messages). It must be the
// file-schema path of a leaf column without the schema root (e.g. "Parent.Child", not
// "parquet_go_root.Parent.Child"). NormalizedPath is joined with PathDelimiter,
// passed to parquet.WithColumnEncrypted as well as used for schema lookup and
// duplicate detection. Value is the RHS
// — either the "@footer-key" sentinel or a base64-encoded AES key —
// interpreted by downstream callers.
type writerColumnKey struct {
	Path           string
	NormalizedPath string
	Value          string
}

// parseWriterColumnKeys normalizes the raw repeatable --writer-column-key
// strings into a single slice. Format validation and duplicate-path rejection
// happen here exactly once; downstream helpers consume the result without
// re-parsing or re-checking.
func parseWriterColumnKeys(rawKeys []string, fieldDelimiter string) ([]writerColumnKey, error) {
	if len(rawKeys) == 0 {
		return nil, nil
	}
	parsed := make([]writerColumnKey, 0, len(rawKeys))
	seen := make(map[string]struct{}, len(rawKeys))
	for _, raw := range rawKeys {
		path, value, found := strings.Cut(raw, "=")
		if !found || path == "" || value == "" {
			return nil, fmt.Errorf("invalid writer column key format [%s], expected 'column.path=base64key'", raw)
		}
		normalized := NormalizeFieldPath(path, fieldDelimiter)
		if _, ok := seen[normalized]; ok {
			return nil, fmt.Errorf("duplicate writer column key path [%s]", path)
		}
		seen[normalized] = struct{}{}
		parsed = append(parsed, writerColumnKey{
			Path:           path,
			NormalizedPath: normalized,
			Value:          value,
		})
	}
	return parsed, nil
}

func writerEncryptionOpts(option WriteOption, columnKeys []writerColumnKey) ([]parquet.WriterOption, error) {
	// Defense in depth: kong's enum constraint already rejects unknown
	// algorithms at parse time, but Go callers of writerEncryptionOpts (such
	// as the unit tests) bypass that check, so guard here too. The empty
	// string is accepted as "use the parquet-go default" so that zero-value
	// WriteOption values (no CLI parsing) keep working.
	switch option.EncryptionAlgorithm {
	case "", writerEncryptionAlgorithmAESGCMV1, writerEncryptionAlgorithmAESGCMCTRV1:
	default:
		return nil, fmt.Errorf("invalid encryption algorithm [%s]", option.EncryptionAlgorithm)
	}

	if !writerEncryptionRequested(option) {
		return nil, nil
	}
	if option.WriterFooterKey == nil {
		return nil, fmt.Errorf("--writer-footer-key is required for encryption")
	}

	footerKey, err := decodeBase64(*option.WriterFooterKey)
	if err != nil {
		return nil, fmt.Errorf("invalid base64 writer footer key: %w", err)
	}
	if err := validateAESKey("writer footer key", footerKey); err != nil {
		return nil, err
	}

	opts := []parquet.WriterOption{parquet.WithFooterKey(footerKey)}
	aadOpts, err := writerAADPrefixOpts(option)
	if err != nil {
		return nil, err
	}
	opts = append(opts, aadOpts...)
	for _, ck := range columnKeys {
		if ck.Value == writerColumnKeyFooterSentinel {
			opts = append(opts, parquet.WithColumnEncrypted(keyColumnPath(ck.NormalizedPath), parquet.ColumnFooterKey()))
			continue
		}

		key, err := decodeBase64(ck.Value)
		if err != nil {
			return nil, fmt.Errorf("invalid base64 writer column key for [%s]: %w", ck.Path, err)
		}
		if err := validateAESKey("writer column key for ["+ck.Path+"]", key); err != nil {
			return nil, err
		}

		opts = append(opts, parquet.WithColumnEncrypted(keyColumnPath(ck.NormalizedPath), parquet.ColumnKey(key)))
	}

	if option.PlaintextFooter {
		opts = append(opts, parquet.WithPlaintextFooter(true))
	}
	if option.EncryptionAlgorithm == writerEncryptionAlgorithmAESGCMCTRV1 {
		opts = append(opts, parquet.WithEncryptionAlgorithm(parquet.EncryptionAESGCMCTRV1))
	}

	return opts, nil
}

func validateWriterColumnKeySchemaPaths(columnKeys []writerColumnKey, pathToLeaf map[string]int32) error {
	if len(columnKeys) == 0 || pathToLeaf == nil {
		return nil
	}
	for _, ck := range columnKeys {
		if _, ok := pathToLeaf[ck.NormalizedPath]; !ok {
			return fmt.Errorf("writer column key path [%s] not found in schema (use the file-schema form without the schema root, e.g. Parent.Child)", ck.Path)
		}
	}
	return nil
}

// writerSchemaPathToLeaf maps the canonical user-facing form of a leaf
// column path — the file path below the schema root, joined with
// PathDelimiter — to the leaf's schema element index. Only one form is
// accepted on purpose: allowing multiple forms lets the same logical column
// appear twice in a --writer-column-key list under different spellings, which
// would produce two WithColumnEncrypted calls for the same leaf with
// conflicting keys.
func writerSchemaPathToLeaf(schemaHandler *parquet.SchemaHandler) map[string]int32 {
	leaves := schemaHandler.Leaves()
	m := make(map[string]int32, len(leaves))
	for _, leaf := range leaves {
		m[strings.Join(schemaHandler.Path(leaf), PathDelimiter)] = leaf
	}
	return m
}

// writerEncryptAllColumnsOpts returns one WithColumnEncrypted(path,
// ColumnFooterKey()) option for every leaf column in schemaHandler that the
// user has not already listed in --writer-column-key. It is the CLI-level
// implementation of --encrypt-all-columns: parquet-go's default treatment of
// unlisted columns is plaintext, so to encrypt them with the footer key we
// must enumerate them explicitly.
//
// pathToLeaf must be writerSchemaPathToLeaf(schemaHandler); the caller
// passes it in so the orchestrator can share one map with
// validateWriterColumnKeySchemaPaths instead of rebuilding it here. Every
// entry in columnKeys must have a NormalizedPath that resolves in
// pathToLeaf — writerColumnEncryptionSchemaOpts enforces this by calling
// validateWriterColumnKeySchemaPaths first; callers must not invoke this
// helper without satisfying that contract.
func writerEncryptAllColumnsOpts(option WriteOption, columnKeys []writerColumnKey, schemaHandler *parquet.SchemaHandler, pathToLeaf map[string]int32) []parquet.WriterOption {
	if !option.EncryptAllColumns || schemaHandler == nil {
		return nil
	}
	listedLeaves := make(map[int32]struct{}, len(columnKeys))
	for _, ck := range columnKeys {
		listedLeaves[pathToLeaf[ck.NormalizedPath]] = struct{}{}
	}
	var opts []parquet.WriterOption
	for _, leaf := range schemaHandler.Leaves() {
		if _, ok := listedLeaves[leaf]; ok {
			continue
		}
		opts = append(opts, parquet.WithColumnEncrypted(schemaHandler.Path(leaf), parquet.ColumnFooterKey()))
	}
	return opts
}

// writerColumnEncryptionSchemaOpts validates --writer-column-key paths against
// the schema and returns the implicit options needed for --encrypt-all-columns.
// It returns nil opts (and nil error) when neither feature is requested, so
// callers can skip building a schema handler in the common unencrypted path.
// schemaErrPrefix is the message prefix used to wrap factory errors.
func writerColumnEncryptionSchemaOpts(
	option WriteOption,
	columnKeys []writerColumnKey,
	newSchemaHandler func() (*parquet.SchemaHandler, error),
	schemaErrPrefix string,
) ([]parquet.WriterOption, error) {
	if len(columnKeys) == 0 && !option.EncryptAllColumns {
		return nil, nil
	}
	schemaHandler, err := newSchemaHandler()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", schemaErrPrefix, err)
	}
	pathToLeaf := writerSchemaPathToLeaf(schemaHandler)
	if err := validateWriterColumnKeySchemaPaths(columnKeys, pathToLeaf); err != nil {
		return nil, err
	}
	return writerEncryptAllColumnsOpts(option, columnKeys, schemaHandler, pathToLeaf), nil
}

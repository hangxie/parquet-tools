[![](https://img.shields.io/badge/license-BSD%203-blue)](https://github.com/hangxie/parquet-tools/blob/main/LICENSE)
[![](https://img.shields.io/github/v/tag/hangxie/parquet-tools.svg?color=brightgreen&label=version&sort=semver)](https://github.com/hangxie/parquet-tools/releases)
[![[parquet-tools]](https://github.com/hangxie/parquet-tools/actions/workflows/release.yml/badge.svg)](https://github.com/hangxie/parquet-tools/actions/workflows/release.yml)
[![](https://hangxie.github.io/parquet-tools/coverage.svg)](https://hangxie.github.io/parquet-tools/coverage-history.html)

# parquet-tools
A utility to inspect Parquet files.

## Quick Start

Pre-built binaries or packages can be found on the [release page](https://github.com/hangxie/parquet-tools/releases), on Mac you can install with brew:

```bash
$ brew install go-parquet-tools
```

Once it is installed:

```bash
$ parquet-tools
Usage: parquet-tools <command>

A utility to inspect Parquet files, for full usage see https://github.com/hangxie/parquet-tools/blob/main/README.md

Flags:
  -h, --help    Show context-sensitive help.

Commands:
  cat                  Prints the content of a Parquet file, data only.
  import               Create Parquet file from other source data.
  inspect              Inspect Parquet file structure in detail.
  merge                Merge multiple parquet files into one.
  meta                 Prints the metadata.
  retype               Change column type.
  row-count            Prints the count of rows.
  schema               Prints the schema.
  shell-completions    Install/uninstall shell completions
  size                 Prints the size.
  split                Split into multiple parquet files.
  transcode            Transcode Parquet file with different compression.
  version              Show build version.

Run "parquet-tools <command> --help" for more information on a command.

parquet-tools: error: expected one of "cat", "import", "inspect", "merge", "meta", "row-count", ...
```

## Table of Contents

- [parquet-tools](#parquet-tools)
  - [Quick Start](#quick-start)
  - [Table of Contents](#table-of-contents)
  - [Installation](#installation)
    - [Install from Source](#install-from-source)
    - [Download Pre-built Binaries](#download-pre-built-binaries)
    - [Brew Install](#brew-install)
    - [Container Image](#container-image)
    - [Prebuilt RPM and deb Packages](#prebuilt-rpm-and-deb-packages)
  - [Usage](#usage)
    - [Canceling a Command](#canceling-a-command)
    - [Failed Writes](#failed-writes)
    - [Obtain Help](#obtain-help)
    - [Parquet File Location](#parquet-file-location)
      - [File System](#file-system)
      - [S3 Bucket](#s3-bucket)
      - [GCS Bucket](#gcs-bucket)
      - [Azure Storage Container](#azure-storage-container)
      - [HDFS File](#hdfs-file)
      - [HTTP Endpoint](#http-endpoint)
    - [Reading Encrypted Parquet Files](#reading-encrypted-parquet-files)
    - [Writing Encrypted Parquet Files](#writing-encrypted-parquet-files)
    - [Read Limits](#read-limits)
    - [File Format Options](#file-format-options)
      - [Compression Codecs](#compression-codecs)
      - [Compression Levels](#compression-levels)
      - [Data Page Version](#data-page-version)
      - [Writer Tuning Options](#writer-tuning-options)
      - [Encoding](#encoding)
    - [Geo Data Type Support](#geo-data-type-support)
      - [GEOGRAPHY/GEOMETRY vs GeoParquet](#geographygeometry-vs-geoparquet)
      - [Geospatial Format](#geospatial-format)
    - [Variant Data Type Support](#variant-data-type-support)
      - [Physical Storage](#physical-storage)
      - [Logical View](#logical-view)
      - [Advanced: Fine-Grained Compression](#advanced-fine-grained-compression)
      - [Shredded VARIANT](#shredded-variant)
    - [cat Command](#cat-command)
      - [Full Data Set](#full-data-set)
      - [Skip Rows](#skip-rows)
      - [CSV/TSV Format](#csvtsv-format)
      - [Limit Number of Rows](#limit-number-of-rows)
      - [Sampling](#sampling)
      - [Compound Rule](#compound-rule)
      - [Output Format](#output-format)
      - [Non-finite Floating Point Values](#non-finite-floating-point-values)
      - [UNKNOWN Logical Type](#unknown-logical-type)
    - [import Command](#import-command)
      - [Import from CSV](#import-from-csv)
      - [Import from JSON](#import-from-json)
      - [Import from JSONL](#import-from-jsonl)
    - [inspect Command](#inspect-command)
      - [Inspect File Level](#inspect-file-level)
      - [Inspect Row Group Level](#inspect-row-group-level)
      - [Inspect Column Chunk Level](#inspect-column-chunk-level)
      - [Inspect Page Level](#inspect-page-level)
      - [Inspect Encryption](#inspect-encryption)
    - [merge Command](#merge-command)
    - [meta Command](#meta-command)
      - [Show Meta Data](#show-meta-data)
      - [Bloom Filter Sizes](#bloom-filter-sizes)
      - [Meta Encryption](#meta-encryption)
      - [Discovering KMS Key IDs](#discovering-kms-key-ids)
    - [retype Command](#retype-command)
      - [Convert INT96 to Timestamp](#convert-int96-to-timestamp)
      - [Convert BSON to String](#convert-bson-to-string)
      - [Convert VARIANT to String](#convert-variant-to-string)
      - [Convert UUID to String](#convert-uuid-to-string)
      - [Convert Repeated Primitive to LIST](#convert-repeated-primitive-to-list)
      - [Remove Geospatial Logical Type](#remove-geospatial-logical-type)
      - [Remove JSON Logical Type](#remove-json-logical-type)
      - [Convert FLOAT16 to FLOAT32](#convert-float16-to-float32)
    - [row-count Command](#row-count-command)
      - [Show Number of Rows](#show-number-of-rows)
    - [schema Command](#schema-command)
      - [JSON Format](#json-format)
      - [Raw Format](#raw-format)
      - [Go Struct Format](#go-struct-format)
      - [CSV Format](#csv-format)
    - [shell-completions Command (Experimental)](#shell-completions-command-experimental)
      - [Install Shell Completions](#install-shell-completions)
      - [Uninstall Shell Completions](#uninstall-shell-completions)
      - [Use Shell Completions](#use-shell-completions)
    - [size Command](#size-command)
      - [Show Raw Size](#show-raw-size)
      - [Show Footer Size in JSON Format](#show-footer-size-in-json-format)
      - [Show All Sizes in JSON Format](#show-all-sizes-in-json-format)
    - [split Command](#split-command)
      - [Name format](#name-format)
      - [Exact number of output files](#exact-number-of-output-files)
      - [Maximum records in a file](#maximum-records-in-a-file)
    - [transcode Command](#transcode-command)
      - [Change Compression Codec](#change-compression-codec)
      - [Change Data Page Version](#change-data-page-version)
      - [Field-Specific Encoding](#field-specific-encoding)
      - [Control Statistics](#control-statistics)
      - [Field-Specific Compression](#field-specific-compression)
      - [Combine Multiple Options](#combine-multiple-options)
      - [INT96 Field Detection](#int96-field-detection)
    - [version Command](#version-command)
      - [Print Version](#print-version)
      - [Print All Information](#print-all-information)
      - [Print Version and Build Time in JSON Format](#print-version-and-build-time-in-json-format)
      - [Print Version in JSON Format](#print-version-in-json-format)
  - [Credit](#credit)
  - [License](#license)

## Installation

You can choose one of the installation methods from below, the functionality will be mostly the same.

### Install from Source

Good for people who are familiar with [Go](https://go.dev/), you need 1.27 or newer version.

```bash
$ go install github.com/hangxie/parquet-tools@latest
```

This installs the latest release in `$GOPATH/bin`. The CLI reads the module version from Go build information when no version was supplied at link time. If neither is available, it reports `dev`.

> [!TIP]
> If you do not set `GOPATH` environment variable explicitly, then its default value can be obtained by running `go env GOPATH`, usually it is `go/` directory under your home directory.

### Download Pre-built Binaries

Good for people who do not want to build and all other installation approaches do not work.

Go to [release page](https://github.com/hangxie/parquet-tools/releases), pick the release and platform you want to run, download the corresponding gz/zip file, extract it to your local disk, make sure the execution bit is set if you are running on Linux, Mac, or FreeBSD, then run the program.

For Windows 10 on ARM (like Surface Pro X), use windows-arm64, if you are using Windows 11 on ARM, both windows-arm64 and windows-amd64 build should work.

### Brew Install

Mac users can use [Homebrew](https://brew.sh/) to install:

```bash
$ brew install go-parquet-tools
```

To upgrade to the latest version:

```bash
$ brew upgrade go-parquet-tools
```

### Container Image

Container image supports amd64, arm64, and arm/v7, it is hosted in two registries:

* [Docker Hub](https://hub.docker.com/r/hangxie/parquet-tools)
* [GitHub Packages](https://github.com/users/hangxie/packages/container/package/parquet-tools)

You can pull the image from either location:

```bash
$ docker run --rm hangxie/parquet-tools version
v1.58.2
$ podman run --rm ghcr.io/hangxie/parquet-tools version
v1.58.2
```

### Prebuilt RPM and deb Packages

The `go-parquet-tools` RPM and DEB packages are available on the [release page](https://github.com/hangxie/parquet-tools/releases) for amd64/x86_64 and arm64/aarch64. The installed command remains `parquet-tools` at `/usr/bin/parquet-tools`.

Download the package for your architecture, then install it (replace the example version with the release you downloaded):

```bash
# Debian / Ubuntu
$ sudo apt install ./go-parquet-tools_1.58.2_amd64.deb

# RPM-based distributions
$ sudo rpm -Uhv go-parquet-tools-1.58.2-1.x86_64.rpm

$ parquet-tools version
```

#### Migrating from the old package name

The package name changed from `parquet-tools` to `go-parquet-tools` to avoid a collision with Ubuntu's Apache Arrow package. This is a new package identity, not an in-place upgrade of the old name. If you installed an older DEB or RPM from this project, remove it **before** installing the renamed package, since both own `/usr/bin/parquet-tools`:

```bash
# Only if parquet-tools is an older package from this project:
$ sudo apt remove parquet-tools
# Or, on RPM-based distributions:
$ sudo rpm -e parquet-tools
```

Check `apt show parquet-tools` or `rpm -qi parquet-tools` first to identify the installed package. Ubuntu's Apache Arrow `parquet-tools` package is independent: it supplies commands such as `parquet-reader` and `parquet-scan`, has no installed-file conflicts with this package, and can stay installed alongside `go-parquet-tools`. The renamed package does not replace, obsolete, or provide the distro package.

For future upgrades, install a newer `go-parquet-tools` release using the same installation command above. To uninstall, use `sudo apt remove go-parquet-tools` or `sudo rpm -e go-parquet-tools`; this leaves the distro's `parquet-tools` package installed.

## Usage

### Canceling a Command

Press Ctrl+C to cancel an active command. `parquet-tools` also handles `SIGTERM`, allowing long-running reads, writes, and inspection operations to stop cleanly. If stopping takes too long, for example while a cloud upload is being cancelled, press Ctrl+C again (more than two seconds after the first) to exit immediately. That skips the remaining cleanup, so a cancelled S3 multipart upload can leave its uploaded parts in the bucket, as described in [Failed Writes](#failed-writes).

### Failed Writes

When `import`, `merge`, `retype`, `split`, or `transcode` fails partway, it does not write a footer, so the output is not a valid Parquet file holding only some of the rows. Whatever was written to a local or HDFS file stays there, and opening it fails, so remove it before retrying if your workflow picks up every file in a location. After Ctrl+C, closing an HDFS file is not retried, so the file may stay open for writing until HDFS recovers its lease. Uploads to S3, GCS, and Azure are cancelled so they do not complete. Two cases are uncertain: if the command is interrupted while it finishes the file, or closing fails after the footer was written (such as an HDFS close error), a local or HDFS file may be complete and readable even though the command reports an error.

For example, the third line of this JSONL source is not valid JSON, so `import` fails after reading two records and the output cannot be read:

```bash
$ parquet-tools import -f jsonl -m testdata/partial-write.schema -s testdata/partial-write.source /tmp/partial.parquet
parquet-tools: error: invalid JSON string: {"id": 3
$ parquet-tools row-count /tmp/partial.parquet
parquet-tools: error: read footer: get footer tail: file too short for a footer: 4 bytes
```

Cancelling an upload is best effort. If the failure is only reported after the service has already committed the object, such as a network error while waiting for the final response, the object may still be written and may replace an existing one at the target. A large S3 upload goes up in parts, and cleaning those up on cancel needs the `s3:AbortMultipartUpload` permission. Without it, no object appears, but the parts already uploaded stay in the bucket, and are billed, until removed, for example by a lifecycle rule for incomplete multipart uploads; this is not reported as an error. An existing local file is truncated as soon as writing starts, so a failed command leaves it truncated. When `split` fails, the output files it already finished are complete; only the one it was writing is left without a footer.

### Obtain Help
`parquet-tools` provides help information through `-h` flag, whenever you are not sure about a parameter for a command, just add `-h` to the end of the line then it will give you all available options, for example:

```bash
$ parquet-tools inspect -h
Usage: parquet-tools inspect <uri> [flags]

Inspect Parquet file structure in detail.

Arguments:
  <uri>    URI of Parquet file.

Flags:
  -h, --help                        Show context-sensitive help.

      --row-group=INDEX             Row group index to inspect.
      --column-chunk=INDEX          Column chunk index to inspect.
      --page=INDEX                  Page index to inspect.
      --anonymous                   (S3, GCS, and Azure only) object is publicly accessible.
      --http-extra-headers=         (HTTP URI only) extra HTTP headers.
      --http-ignore-tls-error       (HTTP and S3 URI) ignore TLS error.
      --http-multiple-connection    (HTTP URI only) use multiple HTTP connection.
      --ignore-crc                  read pages whose stored CRC32 checksum does not match their data instead of failing.
      --object-version=""           (S3, GCS, and Azure only) object version.
```

Most commands can output JSON format result which can be processed by utilities like [jq](https://stedolan.github.io/jq/) or [JSON parser online](https://jsonparseronline.com/).

### Parquet File Location

`parquet-tools` can read and write parquet files from these locations:
* file system
* AWS Simple Storage Service (S3) bucket
* Google Cloud Storage (GCS) bucket
* Azure Storage Container
* HDFS file

`parquet-tools` can read parquet files from these locations:
* HTTP/HTTPS URL

> [!IMPORTANT]
> You need to have proper permission on the file you are going to process.

#### File System

Local reads share one file descriptor across columns, including when reading thousands of columns.

For files from the file system, you can specify `file://` scheme or just ignore it:

```bash
$ parquet-tools row-count testdata/good.parquet
3
$ parquet-tools row-count file://testdata/good.parquet
3
$ parquet-tools row-count file://./testdata/good.parquet
3
```

An existing local path containing a colon, such as `foo:bar.parquet`, is also
recognized as a file when the prefix is not a supported location scheme. To
make the location explicit, prefix a relative path with `file://./`:

```bash
$ cp testdata/good.parquet foo:bar.parquet
$ parquet-tools row-count foo:bar.parquet
3
$ parquet-tools row-count file://./foo:bar.parquet
3
$ rm foo:bar.parquet
```

When writing a new file whose path contains a colon, use the explicit
`file://./` form because the output path does not exist yet.

Supported location schemes always take precedence over identically named local
paths. This also applies to malformed URLs: for example,
`s3://somewhere/%zz` reports an invalid URL escape instead of reading a local
file at that path. To address that path explicitly as a local file, use the
`file://./` form and URL-escape special characters, such as
`file://./s3://somewhere/%25zz`.

#### S3 Bucket

Use full S3 URL to indicate S3 object location, it starts with `s3://`. You need to make sure you have permission to read or write the S3 object, the easiest way to verify that is using [AWS cli](https://aws.amazon.com/cli/):

```bash
$ aws sts get-caller-identity
{
    "UserId": "REDACTED",
    "Account": "123456789012",
    "Arn": "arn:aws:iam::123456789012:user/redacted"
}
aws s3 ls s3://daylight-openstreetmap/parquet/osm_features/release=v1.58/type=way/20241112_191814_00139_grr7u_0041fe64-a5ba-4375-88bf-ef790dfedfff
2024-11-12 19:26:50  1070476803 20241112_191814_00139_grr7u_0041fe64-a5ba-4375-88bf-ef790dfedfff
$ parquet-tools row-count s3://daylight-openstreetmap/parquet/osm_features/release=v1.58/type=way/20241112_191814_00139_grr7u_0041fe64-a5ba-4375-88bf-ef790dfedfff
7124019
```

If an S3 object is publicly accessible and you do not have AWS credential, you can use `--anonymous` flag to bypass AWS authentication:

```bash
$ aws sts get-caller-identity

Unable to locate credentials. You can configure credentials by running "aws configure".
$ aws s3 --no-sign-request ls s3://daylight-openstreetmap/parquet/osm_features/release=v1.58/type=way/20241112_191814_00139_grr7u_0041fe64-a5ba-4375-88bf-ef790dfedfff
2024-11-12 19:26:50  1070476803 20241112_191814_00139_grr7u_0041fe64-a5ba-4375-88bf-ef790dfedfff
$ parquet-tools row-count --anonymous s3://daylight-openstreetmap/parquet/osm_features/release=v1.58/type=way/20241112_191814_00139_grr7u_0041fe64-a5ba-4375-88bf-ef790dfedfff
7124019
```

S3-compatible object stores such as RustFS, MinIO, Ceph, Garage, SeaweedFS,
Cloudflare R2, and LocalStack can be configured with the standard AWS SDK
endpoint environment variables.
`AWS_ENDPOINT_URL_S3` affects only S3 and takes precedence over the global
`AWS_ENDPOINT_URL`. When either setting selects a custom endpoint,
`parquet-tools` uses path-style bucket addressing and does not query Amazon S3
for the bucket region.

For example, to access a local MinIO server:

```bash
$ export AWS_ENDPOINT_URL_S3=http://localhost:9000
$ export AWS_REGION=us-east-1
$ export AWS_ACCESS_KEY_ID=minioadmin
$ export AWS_SECRET_ACCESS_KEY=minioadmin
$ parquet-tools row-count s3://example-bucket/example.parquet
```

The endpoint and region can also come from the standard AWS shared config
file. Use `--anonymous` for an S3-compatible endpoint that does not require
signed requests.

Optionally, you can specify object version by using `--object-version` when you perform read operation (like cat, row-count, schema, etc.) for S3, `parquet-tools` will access current version if this parameter is omitted.

If version for the S3 object does not exist or bucket does not have version enabled, `parquet-tools` will report error:

```bash
$ parquet-tools row-count s3://daylight-openstreetmap/parquet/osm_features/release=v1.58/type=way/20241112_191814_00139_grr7u_0041fe64-a5ba-4375-88bf-ef790dfedfff --object-version non-existent-version
parquet-tools: error: unable to open file [s3://daylight-openstreetmap/parquet/osm_features/release=v1.58/type=way/20241112_191814_00139_grr7u_0041fe64-a5ba-4375-88bf-ef790dfedfff]: new s3 reader with client: open s3 object: head object: operation error S3: HeadObject, https response error StatusCode: 400, RequestID: TTBSQ5AW6JDA84CR, HostID: I5fmnGiUtkrxDRblY7Nkww10Hu6wc9IyNnk/nA825PEU6Yu7qcZpmXUFoQ7E3nESctHIACjjuEE=, api error BadRequest: Bad Request
```

> [!TIP]
> According to [HeadObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadObject.html) and [GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html), status code for non-existent object or version will be 403 instead of 404 if the caller does not have permission to `ListBucket`, or return 400 if bucket does not have version enabled.

> [!NOTE]
> S3 bucket names containing dots (e.g., `my.bucket.name`) cause TLS certificate validation failures when accessed via [virtual-hosted style URLs](https://docs.aws.amazon.com/AmazonS3/latest/userguide/VirtualHosting.html) because AWS's wildcard certificate `*.s3.amazonaws.com` does not cover multi-level subdomains. Use the `--http-ignore-tls-error` flag to access such buckets. AWS has [postponed deprecation of path-style access](https://aws.amazon.com/blogs/aws/amazon-s3-path-deprecation-plan-the-rest-of-the-story/) multiple times, but virtual-hosted style remains the default for newer buckets.

`parquet-tools` loads only necessary data from S3 bucket, for most cases it is footer only, so it is much faster than downloading the file from S3 bucket and running `parquet-tools` on a local file. Size of the S3 object used in above sample is more than 1GB, but the `row-count` command takes just several seconds to finish.

#### GCS Bucket

Use full [gsutil](https://cloud.google.com/storage/docs/gsutil) URI to point to GCS object location, it starts with `gs://`. You need to make sure you have permission to read or write to the GCS object, either use application default or GOOGLE_APPLICATION_CREDENTIALS, you can refer to [Google Cloud document](https://cloud.google.com/docs/authentication/production#automatically) for more details.

```bash
$ export GOOGLE_APPLICATION_CREDENTIALS=/path/to/service/account/key.json
$ parquet-tools import -s testdata/csv.source -m testdata/csv.schema gs://REDACTED/csv.parquet
$ parquet-tools row-count gs://REDACTED/csv.parquet
7
```

Similar to S3, `parquet-tools` downloads only necessary data from GCS bucket.

If the GCS object is publicly accessible, you can use `--anonymous` option to indicate that anonymous access is expected:

```bash
$ parquet-tools row-count gs://cloud-samples-data/bigquery/us-states/us-states.parquet
parquet-tools: error: failed to create GCS client: dialing: google: could not find default credentials. See https://cloud.google.com/docs/authentication/external/set-up-adc for more information
$ parquet-tools row-count --anonymous gs://cloud-samples-data/bigquery/us-states/us-states.parquet
50
```

Optionally, you can specify object generation by using `--object-version` when you perform read operation (like cat, row-count, schema, etc.), `parquet-tools` will access latest generation if this parameter is omitted.

```bash
$ parquet-tools row-count --anonymous gs://cloud-samples-data/bigquery/us-states/us-states.parquet
50
$ parquet-tools row-count --anonymous --object-version=-1 gs://cloud-samples-data/bigquery/us-states/us-states.parquet
50
```

`parquet-tools` reports error on invalid or non-existent generations:

```bash
$ parquet-tools row-count --anonymous --object-version=123 gs://cloud-samples-data/bigquery/us-states/us-states.parquet
parquet-tools: error: unable to open file [gs://cloud-samples-data/bigquery/us-states/us-states.parquet]: create new reader: storage: object doesn't exist: googleapi: Error 404: No such object: cloud-samples-data/bigquery/us-states/us-states.parquet, notFound
$ parquet-tools row-count --anonymous --object-version=foo-bar gs://cloud-samples-data/bigquery/us-states/us-states.parquet
parquet-tools: error: unable to open file [gs://cloud-samples-data/bigquery/us-states/us-states.parquet]: invalid GCS generation [foo-bar]: strconv.ParseInt: parsing "foo-bar": invalid syntax
```

#### Azure Storage Container

`parquet-tools` accepts all common spellings of an Azure blob URI, following the [HDFS URL format](https://docs.microsoft.com/en-us/azure/hdinsight/hdinsight-hadoop-use-blob-storage#access-files-from-within-cluster):
* one of these schemes:
  * `wasbs://`, the blob-style scheme used by HDFS, with `wasb://` as its alias
  * `abfss://`, the filesystem-style scheme used by ADLS Gen2, Databricks, Synapse, and Fabric, with `abfs://` as its alias
  * `az://`, the scheme used by [adlfs](https://github.com/fsspec/adlfs)
* container as user name, followed by
* storage account as host, followed by
* blob name as path

> [!NOTE]
> Although `wasb://` and `abfs://` mean plain HTTP in Hadoop, `parquet-tools` treats them as naming aliases only: all Azure schemes use HTTPS.

The host can carry either the blob endpoint suffix `.blob.core.windows.net` or the DFS endpoint suffix `.dfs.core.windows.net`: ADLS Gen2 serves the same data on both, and `parquet-tools` translates a DFS host to the blob host that the Azure SDK talks to. These URIs all refer to the same blob:

> wasbs://laborstatisticscontainer@azureopendatastorage.blob.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
>
> abfss://laborstatisticscontainer@azureopendatastorage.dfs.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
>
> az://laborstatisticscontainer@azureopendatastorage.dfs.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet

means the parquet file is at:
* storage account `azureopendatastorage`
* container `laborstatisticscontainer`
* blob `lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet`

`az://` additionally accepts a shorthand form that omits the storage account, which then has to come from the `AZURE_STORAGE_ACCOUNT_NAME` environment variable:

```bash
$ AZURE_STORAGE_ACCOUNT_NAME=azureopendatastorage parquet-tools row-count --anonymous az://laborstatisticscontainer/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
6582726
$ parquet-tools row-count --anonymous az://laborstatisticscontainer/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
parquet-tools: error: unable to open file [az://laborstatisticscontainer/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet]: az:// URI without a storage account requires environment variable AZURE_STORAGE_ACCOUNT_NAME to name it
```

`parquet-tools` uses `AZURE_STORAGE_ACCESS_KEY` environment variable to identify access:

```bash
$ AZURE_STORAGE_ACCESS_KEY=REDACTED parquet-tools import -s testdata/csv.source -m testdata/csv.schema wasbs://REDACTED@REDACTED.blob.core.windows.net/test/csv.parquet
$ AZURE_STORAGE_ACCESS_KEY=REDACTED parquet-tools row-count wasbs://REDACTED@REDACTED.blob.core.windows.net/test/csv.parquet
7
```

If the blob is publicly accessible, either unset `AZURE_STORAGE_ACCESS_KEY` or use `--anonymous` option to indicate that anonymous access is expected:

```bash
$ AZURE_STORAGE_ACCESS_KEY= parquet-tools row-count wasbs://laborstatisticscontainer@azureopendatastorage.blob.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
6582726
$ parquet-tools row-count --anonymous wasbs://laborstatisticscontainer@azureopendatastorage.blob.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
6582726
```

Optionally, you can specify object version by using `--object-version` when you perform read operation (like cat, row-count, schema, etc.) for Azure blob, `parquet-tools` will access current version if this parameter is omitted.

> [!NOTE]
> Azure blob returns different errors for non-existent version and invalid version id:
```bash
$ parquet-tools row-count --anonymous wasbs://laborstatisticscontainer@azureopendatastorage.blob.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet --object-version foo-bar
parquet-tools: error: unable to open file [wasbs://laborstatisticscontainer@azureopendatastorage.blob.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet]: HEAD https://azureopendatastorage.blob.core.windows.net/laborstatisticscontainer/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
                      --------------------------------------------------------------------------------
                      RESPONSE 400: 400 Value for one of the query parameters specified in the request URI is invalid.
                      ERROR CODE UNAVAILABLE
                      --------------------------------------------------------------------------------
                      Response contained no body
                      --------------------------------------------------------------------------------
$ parquet-tools row-count --anonymous wasbs://laborstatisticscontainer@azureopendatastorage.blob.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet --object-version 2025-05-20T01:27:08.0552942Z
parquet-tools: error: unable to open file [wasbs://laborstatisticscontainer@azureopendatastorage.blob.core.windows.net/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet]: HEAD https://azureopendatastorage.blob.core.windows.net/laborstatisticscontainer/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
                      --------------------------------------------------------------------------------
                      RESPONSE 404: 404 The specified blob does not exist.
                      ERROR CODE: BlobNotFound
                      --------------------------------------------------------------------------------
                      Response contained no body
                      --------------------------------------------------------------------------------
```

Similar to S3 and GCS, `parquet-tools` downloads only necessary data from blob.

#### HDFS File

`parquet-tools` can read and write files under HDFS with schema `hdfs://username@hostname:port/path/to/file`, if `username` is not provided then current OS user will be used.

```bash
$ parquet-tools import -f jsonl -m testdata/jsonl.schema -s testdata/jsonl.source hdfs://localhost:9000/temp/good.parquet
parquet-tools: error: failed to create JSON writer: failed to open HDFS source [hdfs://localhost:9000/temp/good.parquet]: create hdfs file "/temp/good.parquet": create /temp/good.parquet: permission denied
$ parquet-tools import -f jsonl -m testdata/jsonl.schema -s testdata/jsonl.source hdfs://root@localhost:9000/temp/good.parquet
$ parquet-tools row-count hdfs://localhost:9000/temp/good.parquet
10
```

Similar to cloud storage, `parquet-tools` downloads only necessary data from HDFS.

HDFS readers share a pool of up to 256 data streams per input file. Files with more columns can be read within that limit. When a column’s stream has been evicted, the reader reopens it at its saved offset.

#### HTTP Endpoint

`parquet-tools` supports URI with `http` or `https` scheme, the remote server needs to support [Range header](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Range), particularly with unit of `bytes`.

Every request must be answered with `206 Partial Content` and the requested bytes. If the first request, which probes the file size, gets `200 OK`, the server is taken to ignore `Range` and the command fails with `does not support range`. Any other status, on that probe or on a later read, fails the command and names the status, such as the `403` an expired presigned URL returns. Up to v1.58.3, an error page or a whole object sent in reply to a range read was taken as file data, so the command failed later with a decoding error.

HTTP endpoint does not support write operation so it cannot be used as destination of `import`, `merge`, or `split` command.

These options can be used along with HTTP endpoints:
* `--http-multiple-connection` will enable dedicated transport for concurrent requests, `parquet-tools` will establish multiple TCP connections to remote server. This may or may not have performance impact depending on how remote server handles concurrent connections, it is recommended to leave it to default `false` value for all commands except `cat`, and test performance carefully with `cat` command.
* `--http-extra-headers` in the format of `key1=value1,key2=value2,...`, they will be used as extra HTTP headers, a use case is to provide `Authorization` header or JWT token that is required by remote server.
* `--http-ignore-tls-error` will ignore TLS errors, this is generally a bad idea.

```bash
$ parquet-tools row-count https://azureopendatastorage.blob.core.windows.net/laborstatisticscontainer/lfs/part-00000-tid-6312913918496818658-3a88e4f5-ebeb-4691-bfb6-e7bd5d4f2dd0-63558-c000.snappy.parquet
6582726
$ parquet-tools size https://dpla-provider-export.s3.amazonaws.com/2021/04/all.parquet/part-00000-471427c6-8097-428d-9703-a751a6572cca-c000.snappy.parquet
4632041101
```

Similar to S3 and other remote endpoints, `parquet-tools` downloads only necessary data from remote server through [Range header](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Range).

> [!TIP]
> `parquet-tools` will use HTTP/2 if remote server supports this, however you can disable this if things are not working well by setting environment variable `GODEBUG` to `http2client=0`:

```bash
$ parquet-tools row-count https://...
2022/09/05 09:54:52 protocol error: received DATA after END_STREAM
2022/09/05 09:54:52 protocol error: received DATA after END_STREAM
2022/09/05 09:54:53 protocol error: received DATA after END_STREAM
2022/09/05 09:54:53 protocol error: received DATA after END_STREAM
2022/09/05 09:54:53 protocol error: received DATA after END_STREAM
2022/09/05 09:54:53 protocol error: received DATA after END_STREAM
2022/09/05 09:54:53 protocol error: received DATA after END_STREAM
2022/09/05 09:54:53 protocol error: received DATA after END_STREAM
2022/09/05 09:54:53 protocol error: received DATA after END_STREAM
18141856

$ GODEBUG=http2client=0 parquet-tools row-count https://...
18141856
```

### Reading Encrypted Parquet Files

Read commands support AES-GCM encrypted Parquet files with explicit base64-encoded keys.

**Note on KMS:** KMS (Key Management Service) use cases are not directly supported. If your files are protected by a KMS, you must manually retrieve the key value from the KMS provider and provide it through the CLI parameters below.

All supplied key and AAD values must be standard base64 with padding (RFC 4648 §4). URL-safe and unpadded variants are rejected. Footer and column keys must decode to 16 bytes (AES-128), 24 bytes (AES-192), or 32 bytes (AES-256); a key of any other length is rejected before the file is opened.

* `--footer-key`: AES-128, AES-192, or AES-256 footer key.
* `--column-key`: column key in `column.path=base64key` form; repeat the flag for multiple columns.
* `--aad-prefix`: base64-encoded AAD prefix the file was written with. The rules below apply however the prefix is supplied: `--aad-prefix`, `--aad-prefix-env`, or `aad_prefix` in `--key-file`. An empty value is rejected in all three. Whether it is needed depends on how the file was written:
  * Written with `--writer-supply-aad-prefix`, so the prefix is not saved in the file: `--aad-prefix` is required.
  * Written with a prefix saved in the file (the default): `--aad-prefix` is optional. When given, it must equal the saved prefix, which catches a file that was moved or swapped.
  * Written without a prefix: `--aad-prefix` must not be given.

  Up to v1.57.4, a supplied prefix was ignored unless the file required one, so a read with a wrong or unneeded prefix succeeded; both now fail. A key file that sets `aad_prefix` therefore no longer reads files written without a prefix.
* `--footer-key-env`, `--aad-prefix-env`: name of an environment variable holding the value the plain flag would take.
* `--column-key-env`: column key in `column.path=ENV_NAME` form, where the variable holds the base64 key; repeat the flag for multiple columns.

Nested paths in field and column parameters use `.` as their delimiter by default. Set `--field-delimiter` to use another non-empty string that does not contain `=` (the assignment separator). This is useful when a field name contains a literal dot: for example, `--field-delimiter=/ --column-key 'user.info/ssn=KEY'` addresses the nested field `ssn` under a field literally named `user.info`. The delimiter applies to `--column-key`, `--writer-column-key`, `--field-encoding`, `--field-compression`, `--field-bloom-filter`, and column paths in key files.

For example:

```bash
$ parquet-tools cat --footer-key MDEyMzQ1Njc4OTAxMjM0NQ== encrypted.parquet

$ parquet-tools cat \
    --footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --column-key double_field=MTIzNDU2Nzg5MDEyMzQ1MA== \
    --column-key float_field=MTIzNDU2Nzg5MDEyMzQ1MQ== \
    encrypted.parquet

$ parquet-tools cat \
    --footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --aad-prefix dGVzdGVy \
    encrypted.parquet
```

The `-env` flags keep the key itself out of shell history and `ps` output, since only the variable's name is on the command line:

```bash
$ export PARQUET_FOOTER_KEY=MDEyMzQ1Njc4OTAxMjM0NQ==
$ export PARQUET_DOUBLE_KEY=MTIzNDU2Nzg5MDEyMzQ1MA==
$ parquet-tools cat \
    --footer-key-env PARQUET_FOOTER_KEY \
    --column-key-env double_field=PARQUET_DOUBLE_KEY \
    encrypted.parquet
```

A key file does the same for a whole set of keys; pass it with `--key-file`:

```bash
$ parquet-tools cat --key-file ~/.parquet/keys.json encrypted.parquet
```

The file is JSON with all fields optional:

```json
{
  "footer_key":  "base64-encoded AES-128/192/256 key",
  "aad_prefix":  "base64-encoded AAD prefix",
  "column_keys": {
    "user.email": "base64-encoded AES key",
    "user.ssn":   "base64-encoded AES key"
  }
}
```

Unknown fields and trailing data in the JSON file are rejected. Set the file's permissions to `600` to prevent other users from reading it:

```bash
chmod 600 ~/.parquet/keys.json
```

To keep key material out of the file as well, name an environment variable instead of giving the value. Each field has an `_env` variant that holds the name of a variable, and the variable holds the same base64 value the plain field would:

```json
{
  "footer_key_env":  "PARQUET_FOOTER_KEY",
  "aad_prefix_env":  "PARQUET_AAD_PREFIX",
  "column_keys_env": {
    "user.email": "PARQUET_EMAIL_KEY",
    "user.ssn":   "PARQUET_SSN_KEY"
  }
}
```

```bash
$ export PARQUET_FOOTER_KEY=MDEyMzQ1Njc4OTAxMjM0NQ==
$ export PARQUET_AAD_PREFIX=... PARQUET_EMAIL_KEY=... PARQUET_SSN_KEY=...
$ parquet-tools cat --key-file ~/.parquet/keys.json encrypted.parquet
```

There is no precedence between the ways of supplying keys, because they cannot be combined:

1. On the command line, choose one of three: plain flags (`--footer-key`, `--aad-prefix`, `--column-key`), `-env` flags (`--footer-key-env`, `--aad-prefix-env`, `--column-key-env`), or `--key-file`. Using flags from more than one of them is an error, even for different values, such as `--footer-key` with `--column-key-env`, or `--key-file` with `--aad-prefix`.
2. Inside a key file, choose one of two: plain fields (`footer_key`, `aad_prefix`, `column_keys`) or `_env` fields (`footer_key_env`, `aad_prefix_env`, `column_keys_env`). A file with fields of both kinds is an error, even for different values, such as `footer_key_env` with `column_keys`. A field counts as given even when its value is an empty string or an empty object. An empty `footer_key` or `aad_prefix` is an error, as is an `_env` field with an empty name; up to v1.57.4 an empty `footer_key` or `aad_prefix` was silently ignored.

Either error stops the command before it reads any data. Every variable named, on the command line or in the key file, must be set and non-empty; otherwise the command fails and names the variable. Whitespace around a variable's value is ignored.

> [!IMPORTANT]
> **Changed behavior.** Up to v1.57.4, `--key-file` could be combined with the plain flags, which overrode the file's values. That combination is now rejected. Put every key in the key file, or pass them all as flags.

> [!WARNING]
> **Plain key values are deprecated**, both the flags (`--footer-key`, `--aad-prefix`, `--column-key`, `--writer-footer-key`, `--writer-aad-prefix`, `--writer-column-key`) and the key file fields (`footer_key`, `aad_prefix`, `column_keys`). They still work for now. A future release will print a warning when one is used, and a later one will remove them and accept only the environment-variable forms; see [#1192](https://github.com/hangxie/parquet-tools/issues/1192). Move over by putting each value in an environment variable and switching to the `-env` flag or `_env` field.

Environment variables are visible to other processes of the same user, so this keeps keys off disk and off the command line and lets a secret manager or CI system inject them, but it does not hide them from that user.

These flags — including `--key-file` — are available on `cat`, `schema`, `meta`, `size`, `row-count`, `inspect`, `split`, `retype`, `merge`, and `transcode`. For `merge`, all encrypted source files must use the same supplied key set. To merge files with different keys, first strip encryption by transcoding each file to a plain Parquet file, then merge the plain outputs.

> [!NOTE]
> **Partial keys and plaintext-signed footers.** Files with a plaintext-signed footer (PAR1 with per-column encryption) expose structural metadata — row counts, sizes, schema, encodings, and `key_metadata` hints — without any keys. Commands that only read footer/column metadata (`schema`, `row-count`, `size`, `meta`, `inspect` at file or row-group level) succeed on such files even when some or all column keys are missing. Missing-key errors are deferred to the moment an encrypted column's data or page-level details are actually requested (e.g. `cat`, or `inspect --column-chunk N` on an encrypted column). Files with an encrypted footer (PARE) still require the footer key to read anything.

### Writing Encrypted Parquet Files

Writer-encryption flags are available on `import`, `transcode`, `split`, `merge`, and `retype`. They accept explicit base64-encoded AES keys; KMS and `key_metadata` resolution are not supported when writing, so provide the raw key values through CLI flags. For `split`, the same encryption settings apply to every output file.

Command-line arguments can be visible in shell history and process listings. Avoid passing production key material directly on shared systems; use short-lived shells, clear shell history, and prefer local operational controls that limit process inspection.

All writer keys must be standard base64 with padding (RFC 4648 §4) and must decode to 16 bytes (AES-128), 24 bytes (AES-192), or 32 bytes (AES-256). URL-safe and unpadded variants are rejected.

`--writer-footer-key` is required for every encryption mode. It encrypts the footer; with `--plaintext-footer` it signs the footer with AES-GCM instead. It is also the key used for any column whose `--writer-column-key` directive selects the footer key, and for unlisted columns when `--encrypt-all-columns` is set.

`--writer-column-key column.path=VALUE` selects per-column encryption for the listed column. `column.path` is the file-schema path of a leaf column **without** the schema root (e.g. `Parent.Child`, not `parquet_go_root.Parent.Child`) and uses `--field-delimiter` between components. `VALUE` is either a base64-encoded AES key (the column gets its own dedicated key) or the literal `@footer-key` (the column is encrypted with `--writer-footer-key`). The leading `@` is outside the base64 alphabet, so the sentinel cannot collide with a key value.

`@footer-key` always stands where a key value would: as `VALUE` here, as a `column_keys` value in a key file, or as the content of the variable named by `--writer-column-key-env` or `column_keys_env`. It is not accepted in place of a variable's name.

By default, columns not listed in `--writer-column-key` are written as plaintext. Set `--encrypt-all-columns` to encrypt every leaf column not otherwise listed with `--writer-footer-key`.

`--writer-aad-prefix` sets a base64-encoded AAD prefix that is bound into every encrypted module, typically naming the file's identity such as a table or path. It is independent of any `--aad-prefix` used to read the source, and requires `--writer-footer-key`. By default the prefix is stored in the file. That still authenticates the contents, and a reader that passes `--aad-prefix` detects a moved or swapped file because the stored prefix does not match; a reader that omits it accepts whatever prefix the file carries. To make the prefix mandatory for readers, also set `--writer-supply-aad-prefix`. The prefix is then left out of the file, readers must pass it with `--aad-prefix`, and a read with the wrong prefix fails to authenticate.

```bash
$ parquet-tools transcode \
    -s testdata/good.parquet \
    --writer-footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --writer-aad-prefix dGVzdGVy \
    --writer-supply-aad-prefix \
    /tmp/aad.parquet
$ parquet-tools row-count --footer-key MDEyMzQ1Njc4OTAxMjM0NQ== --aad-prefix dGVzdGVy /tmp/aad.parquet
3
```

`--writer-footer-key-env ENV_NAME`, `--writer-aad-prefix-env ENV_NAME` and `--writer-column-key-env column.path=ENV_NAME` take the value from an environment variable instead, so it stays off the command line. They follow the same rules as the reader's `-env` flags in [Reading Encrypted Parquet Files](#reading-encrypted-parquet-files), including the deprecation of the plain flags. Plain writer flags, `-env` writer flags, and `--writer-key-file` are likewise mutually exclusive, so with `-env` flags a column that should use the footer key takes a variable holding the sentinel: `export SHOE_NAME_KEY=@footer-key`, then `--writer-column-key-env shoe_name=SHOE_NAME_KEY`. The rule applies to reader keys and writer keys separately: a command may read with `--key-file` and write with `--writer-footer-key-env`.

To keep writer keys out of shell history and `ps` output, use `--writer-key-file` instead:

```bash
$ parquet-tools import -f csv \
    -s testdata/csv.source \
    -m testdata/csv.schema \
    --writer-key-file ~/.parquet/writer-keys.json \
    output.parquet
```

`--writer-key-file` uses the same JSON schema as `--key-file`, and `aad_prefix` there sets the writer AAD prefix:

```json
{
  "footer_key":  "base64-encoded AES-128/192/256 key",
  "aad_prefix":  "base64-encoded AAD prefix",
  "column_keys": {
    "col.path":  "base64-encoded AES key",
    "other.col": "@footer-key"
  }
}
```

Up to v1.57.4 the writer ignored `aad_prefix`; a writer key file that sets it now binds the output to that prefix. Such files still read without `--aad-prefix`, because the prefix is stored unless `--writer-supply-aad-prefix` is given.

Unknown fields and trailing data in the JSON file are rejected. Recommend `chmod 600` on the file. The `footer_key_env`, `aad_prefix_env` and `column_keys_env` variants work here too, with the same rules and the same deprecation of plain values, as described in [Reading Encrypted Parquet Files](#reading-encrypted-parquet-files). In an `_env` file, `@footer-key` goes in the variable, as with the `-env` flags.

Supported write scenarios:

| Scenario | Flags | Result |
| -------- | ----- | ------ |
| Encrypted footer, all columns plaintext | `--writer-footer-key` | Encrypted `PARE` footer; every column ships plaintext (the footer key is needed to read footer metadata but not column data) |
| Encrypted footer, some columns with dedicated keys | `--writer-footer-key`, one or more `--writer-column-key column.path=base64key` | Encrypted `PARE` footer; listed columns use their dedicated keys; unlisted columns ship plaintext |
| Encrypted footer, some columns use the footer key | `--writer-footer-key`, one or more `--writer-column-key column.path=@footer-key` | Encrypted `PARE` footer; listed columns are encrypted with the footer key; unlisted columns ship plaintext |
| Encrypted footer, every column encrypted | `--writer-footer-key`, `--encrypt-all-columns` | Encrypted `PARE` footer; every column is encrypted with the footer key |
| Encrypted footer, mixed dedicated keys + footer-key fill-in | `--writer-footer-key`, `--writer-column-key column.path=base64key` (one or more), `--encrypt-all-columns` | Encrypted `PARE` footer; listed columns use their dedicated keys; unlisted columns use the footer key |
| Plaintext footer, some columns encrypted | `--writer-footer-key`, one or more `--writer-column-key column.path=base64key` (or `=@footer-key`), `--plaintext-footer` | Plaintext `PAR1` footer signed by the footer key; listed columns are encrypted; unlisted columns ship plaintext |
| Plaintext footer, every column encrypted | `--writer-footer-key`, `--encrypt-all-columns`, `--plaintext-footer` | Plaintext `PAR1` footer signed by the footer key; every column is encrypted with the footer key |
| Plaintext footer, no columns encrypted (sign-only) | `--writer-footer-key`, `--plaintext-footer` | Plaintext `PAR1` footer signed by the footer key; every column ships plaintext. Provides footer integrity (tamper detection of schema, statistics, offsets) without confidentiality |

> [!NOTE]
> **Default treatment of unlisted columns is plaintext.** This mirrors the underlying parquet-go writer default. If you want every column encrypted with the footer key (the previous all-or-nothing behavior), add `--encrypt-all-columns`. `--plaintext-footer` no longer implies any column encryption on its own; without column flags it produces a sign-only file where the footer signature still proves the schema and statistics have not been altered.

> [!NOTE]
> **Encrypted footer with all columns plaintext (`--writer-footer-key` alone) is permitted by the Parquet spec, but does not really make sense (personal opinion).** The footer key is required to read the footer metadata, yet the column data itself is exposed in the clear — anyone with file access can scan column values without ever obtaining the footer key. If your goal is to protect data, pair `--writer-footer-key` with `--writer-column-key` and/or `--encrypt-all-columns`.

Examples:

```bash
# Encrypted footer; every column ships plaintext.
$ parquet-tools import -f csv \
    -s testdata/csv.source \
    -m testdata/csv.schema \
    --writer-footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    /tmp/encrypted-footer.parquet

# Encrypted footer; Bool gets its own key, every other column ships plaintext.
$ parquet-tools import -f csv \
    -s testdata/csv.source \
    -m testdata/csv.schema \
    --writer-footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --writer-column-key Bool=MTIzNDU2Nzg5MDEyMzQ1MA== \
    /tmp/mixed-columns.parquet

# Encrypted footer; every column encrypted with the footer key.
$ parquet-tools import -f csv \
    -s testdata/csv.source \
    -m testdata/csv.schema \
    --writer-footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --encrypt-all-columns \
    /tmp/encrypted-all.parquet

# Plaintext signed footer; shoe_name is encrypted with the footer key; other
# columns ship plaintext.
$ parquet-tools transcode \
    -s testdata/good.parquet \
    --writer-footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --writer-column-key shoe_name=@footer-key \
    --plaintext-footer \
    /tmp/plaintext-footer.parquet
```

`--encryption-algorithm` controls the Parquet modular encryption algorithm used when `--writer-footer-key` is set. It does not enable encryption on its own: with no other encryption flag the file is written unencrypted, and the other encryption flags (`--plaintext-footer`, `--encrypt-all-columns`, `--writer-column-key`) all require `--writer-footer-key`.

* `AES-GCM-V1` (default): authenticates every encrypted module.
* `AES-GCM-CTR-V1`: uses AES-CTR for page bodies. This has lower overhead, but page body tampering is not detected by the cipher.

To transcode an encrypted source and write it with different output keys, combine reader and writer key files:

```bash
$ parquet-tools transcode \
    -s encrypted-source.parquet \
    --key-file ~/.parquet/reader-keys.json \
    --writer-key-file ~/.parquet/writer-keys.json \
    re-encrypted-output.parquet
```

To decrypt a file, give only the reader keys. With no writer-encryption flag the output is a plain Parquet file that any tool can read without keys:

```bash
$ parquet-tools transcode \
    -s testdata/encrypted-footer.parquet \
    --key-file testdata/key-file-all.json \
    /tmp/decrypted.parquet
$ parquet-tools row-count /tmp/decrypted.parquet
50
```

### Read Limits

Every command that reads Parquet pages guards against pages crafted to exhaust memory, with three limits that each default to 256 MB:

* `--max-page-size` - the size of a page as stored in the file.
* `--max-decompressed-size` - the size of a page once decompressed, including its levels, whether or not it is compressed.
* `--max-decoded-batch-bytes` - the `DELTA_BYTE_ARRAY` value bytes decoded per batch of 1,024 values. `DELTA_BYTE_ARRAY` stores each value as the length of a prefix shared with the previous value plus the remaining suffix, so a page of a few hundred bytes can decode to gigabytes of values that keep growing. The limit exists for that expansion; a value that repeats the previous one shares its memory and does not count. It counts only `DELTA_BYTE_ARRAY` and `DELTA_LENGTH_BYTE_ARRAY` values, and values in other encodings are bounded through the page size limits instead.

Parquet itself sets no such limits, so a valid file with very large pages or values can exceed them. A read that hits one fails and names the flag to raise:

```bash
$ parquet-tools cat --format jsonl testdata/delta-byte-array-bomb.parquet
parquet-tools: error: failed to cat: read by number: fetch column data: reader cursor is invalid; reset required: column value: read rows: read page: read data page body: read data page values: byte array of 524288 bytes exceeds remaining batch budget of 262144 bytes under the 268435456-byte limit (see --max-decoded-batch-bytes)
```

Each flag takes a byte count, `0` for the default, or `-1` to disable the limit, which is unsafe for files you do not trust. Write `-1` with an equals sign so it is not taken for a flag:

```bash
$ parquet-tools cat --format jsonl --max-decoded-batch-bytes=-1 --limit 1 testdata/delta-byte-array-bomb.parquet | wc -c
525
```

Raising one limit can just move the failure to the next, since a large page usually needs both `--max-page-size` and `--max-decompressed-size`. The limits bound individual pages and batches, not the memory of the whole process.

Two checks apply whatever the flags say. A page that decompresses to more than the size its header declares fails as soon as it passes that size, and a footer or page index whose length runs past the end of the file fails before it is read. Up to v1.58.3, `--max-decompressed-size=-1` let such a page decompress in full before failing, and `inspect --page` allocated an oversized page index before its read failed.

To keep the whole process within a memory budget, such as a container's, set Go's `GOMEMLIMIT` environment variable:

```bash
$ GOMEMLIMIT=1GiB parquet-tools cat --format jsonl --max-decoded-batch-bytes=-1 large.parquet
```

It is a soft limit: as memory nears it, the Go runtime collects garbage more often, which can let a read finish that would otherwise be killed for running out of memory. It does not stop a read whose data really needs more memory than that.

### File Format Options

This section describes format options for commands that write Parquet files, including compression, data page version, and encoding settings.

Files written by `import`, `merge`, `retype`, `split`, and `transcode` record `parquet-tools <CLI version> parquet <library version>` in the `created_by` footer field. The CLI version matches `parquet-tools version`. Builds without version information use `dev` for the missing version.

#### Compression Codecs

The `--compression` / `-z` parameter sets the file-level default compression codec for commands that expose physical write options: `import` and `transcode`. Different compression codecs offer different trade-offs between compression ratio, speed, and compatibility.

The default codec is used only for columns that do not already specify a codec through a more specific setting:

* `import`: column compression in the input schema takes precedence over `--compression`.
* `transcode`: `--field-compression field.path=CODEC` takes precedence over `--compression`; columns without a field-specific codec use the file-level default.

**Supported compression codecs:**
* `BROTLI` - Excellent compression ratio with moderate speed (Note: not supported by most Java tools)
* `GZIP` - Better compression ratio, slower than SNAPPY
* `LZ4_RAW` - LZ4 raw format, fast compression/decompression
* `SNAPPY` - Fast compression/decompression (default for `import` and `transcode`)
* `UNCOMPRESSED` - No compression
* `ZSTD` - Excellent compression ratio with good speed

**Deprecated compression codecs:**
* `LZ4` - Deprecated in Parquet format. Use `LZ4_RAW` instead for LZ4 compression. Written with the Hadoop block framing that parquet-mr and Arrow read; files written by parquet-tools v1.54.3 and earlier carry the LZ4 frame format instead, and both are still read

**Unsupported codecs:**
* `LZO` - Not supported. See [parquet-go#150](https://github.com/hangxie/parquet-go/issues/150) for details.

> [!TIP]
> Choose compression codecs based on your use case:
> - **SNAPPY** (default): Best for balanced performance and moderate compression
> - **ZSTD** or **BROTLI**: Best for storage optimization when compression ratio is priority
> - **GZIP**: Good compression ratio with wide compatibility
> - **LZ4_RAW**: Best for write-heavy workloads requiring maximum speed
> - **UNCOMPRESSED**: Best for debugging or when data is already compressed

#### Compression Levels

The `--compression-level` option is available only for `import` and `transcode`. It accepts repeatable or comma-separated `CODEC=LEVEL` values:

```bash
$ parquet-tools transcode -s input.parquet --compression-level GZIP=9,ZSTD=3 output.parquet
```

The CLI parses each level as a signed 32-bit decimal integer and checks it against the selected codec’s range. Compression levels are file-level writer settings. For `import`, a schema tag can set the level for one column, such as `compression=GZIP:9`, which overrides `--compression-level` for that column. The codec validates a tag's level, so `GZIP:0` is accepted, while `SNAPPY:3` fails before writing. Up to v1.58.3, `import` ignored the level in a schema tag. `transcode --field-compression` takes a codec without a level.

The codec name in `CODEC=LEVEL` selects which compression codec the level applies to anywhere in the output file. It does not need to match `--compression`; it is used for any output column that is eventually written with that codec:

* `import`: a column may use the file-level `--compression` codec, or a codec specified in the schema.
* `transcode`: a column may use the file-level `--compression` codec, or a codec specified with `--field-compression`.

For example, this sets GZIP as the default codec, but also configures ZSTD level `3` for any column that uses ZSTD through the schema or a field-specific compression override:

```bash
$ parquet-tools transcode -s input.parquet -z GZIP --compression-level GZIP=9,ZSTD=3 output.parquet
```

Field-specific compression can therefore be paired with matching file-level compression levels:

```bash
$ parquet-tools transcode -s input.parquet \
    --field-compression shoe_brand=GZIP \
    --field-compression shoe_name=ZSTD \
    --compression-level GZIP=9,ZSTD=3 \
    output.parquet
```

In this example, GZIP-compressed columns use level `9` and ZSTD-compressed columns use level `3`. Columns using codecs without a matching `--compression-level` value use the default level for that codec. A level for a codec that no output column uses is accepted and has no effect. Repeatable flags are processed left to right, and later values override earlier ones for the same codec.

Level validation:

| Codec    | Accepted levels | Notes                                |
| -------- | --------------- | ------------------------------------ |
| `GZIP`   | `1`-`9`         | Parsed and range-checked             |
| `ZSTD`   | `1`-`22`        | Parsed and range-checked             |
| `BROTLI` | `0`-`11`        | Parsed and range-checked             |
| `LZ4`    | `0`-`9`         | Deprecated Parquet codec             |
| `LZ4_RAW` | `0`-`9`         | Parsed and range-checked             |

`SNAPPY` and `UNCOMPRESSED` do not accept compression levels. Invalid formats, unsupported codecs, and out-of-range values fail before writing output.

#### Data Page Version

Use `--data-page-version` to specify the data page format version. This option is available for `import` and `transcode` commands.

Data page version 2 is preferred as it offers better compression efficiency and read performance by separating repetition/definition levels from the data. However, version 1 has wider support among older Parquet readers.

**Supported versions:**
* `1` - DATA_PAGE format (legacy, compatible with older readers)
* `2` - DATA_PAGE_V2 format (default, more efficient, requires Parquet format v2.0 readers)

#### Writer Tuning Options

These options allow fine-grained control over how Parquet files are written.

**Binary Min/Max Bound Length (`--binary-min-max-truncate-length`):**

Sets a target byte limit for min/max statistics and column-index bounds on unannotated binary columns and STRING/UTF8 columns. The maximum target is `2147483647` bytes. The default value `0` leaves bounds untruncated. STRING/UTF8 bounds may exceed the target when a shorter bound would not be valid UTF-8; other annotated binary types are not truncated.

Truncated bounds remain safe for filtering and are marked as inexact in Parquet metadata. The option is available on `import`, `merge`, `retype`, `split`, and `transcode`.

```bash
$ parquet-tools transcode -s input.parquet --binary-min-max-truncate-length 64 output.parquet
```

**Maximum Dictionary Size (`--max-dictionary-size`):**

Limits encoded dictionary value bytes per column and row group. The default value `0` uses the writer default of 1 MiB. When a dictionary reaches the limit, dictionary-encoded columns fall back to plain encoding for subsequent values in that row group.

The option is available on `import`, `merge`, `retype`, `split`, and `transcode`.

```bash
$ parquet-tools transcode -s input.parquet --max-dictionary-size 4194304 output.parquet
```

**Page Size (`--page-size`):**

Controls the target size of data pages in bytes. Smaller pages allow more granular access but increase metadata overhead. Default is `1048576` (1 MB).

```bash
$ parquet-tools import -f csv -s data.csv -m schema.json --page-size 524288 output.parquet
```

**Row Group Size (`--row-group-size`):**

Controls the target size of row groups in bytes. Larger row groups improve compression and reduce metadata overhead, but require more memory during read/write operations. Default is `134217728` (128 MB).

```bash
$ parquet-tools transcode -s input.parquet --row-group-size 268435456 output.parquet
```

**Page Checksums (`--write-crc`):**

Writes a CRC32 checksum into every data and dictionary page header, letting readers detect silent page corruption. Disabled by default. The option is available on `import`, `merge`, `retype`, `split`, and `transcode`.

```bash
$ parquet-tools transcode -s input.parquet --write-crc output.parquet
```

Commands that read values check these checksums and fail when one does not match. Up to v1.58.6 they were not checked, and `--write-crc` on an encrypted file stored checksums of the unencrypted data, which the Parquet specification does not allow. Reading such a file now fails with a CRC mismatch.

Every command that reads Parquet files accepts `--ignore-crc` to skip the check. Use it to look at a damaged file, whose values may then be wrong, or to rewrite an encrypted file from v1.58.6 or earlier with correct checksums:

```bash
$ parquet-tools transcode -s old.parquet --footer-key $KEY --ignore-crc --write-crc --encrypt-all-columns --writer-footer-key $KEY new.parquet
```

**Input Validation (`--enforce-utf8`):**

Rejects invalid UTF-8 sequences (such as unpaired surrogate `\uXXXX` escapes or raw non-UTF-8 bytes) in `STRING`, `UTF8`, `JSON`, and `ENUM` values while importing JSON or CSV input. By default invalid sequences are replaced with the Unicode replacement character; with this flag set, the write fails instead. The option only affects text parsing in `import`; it has no effect on commands that read typed Parquet input.

```bash
$ parquet-tools import -f json -s data.json -m schema.json --enforce-utf8 output.parquet
```

> [!TIP]
> - Use smaller `--page-size` for better random access performance at the cost of higher metadata overhead
> - Use larger `--row-group-size` for better compression ratios, but ensure sufficient memory is available

#### Encoding

Parquet supports various encodings for different data types. Encoding can be specified in the schema file (for `import` command) or via `--field-encoding` option (for `transcode` command).

**Supported encodings and compatible types:**

| Encoding                  | Compatible Types                                  | Description                                                         |
| ------------------------- | ------------------------------------------------- | ------------------------------------------------------------------- |
| `PLAIN`                   | All types                                         | Default encoding, no compression                                    |
| `RLE`                     | BOOLEAN                                           | Run-length encoding for repeated values                             |
| `DELTA_BINARY_PACKED`     | INT32, INT64                                      | Delta encoding for sorted integers (v2 data pages only)             |
| `DELTA_BYTE_ARRAY`        | BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY                  | Delta encoding for strings and fixed-length byte arrays             |
| `DELTA_LENGTH_BYTE_ARRAY` | BYTE_ARRAY                                        | Delta encoding for variable-length byte arrays (v2 data pages only) |
| `BYTE_STREAM_SPLIT`       | FLOAT, DOUBLE, INT32, INT64, FIXED_LEN_BYTE_ARRAY | Byte interleaving for floating-point data                           |
| `RLE_DICTIONARY`          | All types except BOOLEAN                          | Dictionary encoding with RLE, efficient for low-cardinality data    |
| `PLAIN_DICTIONARY`        | All types except BOOLEAN                          | Dictionary encoding (v1 data pages only, use RLE_DICTIONARY for v2) |

> [!NOTE]
> Encodings must be compatible with the field type. Specifying an incompatible encoding will result in an error.
>
> Dictionary encoding on a `BOOLEAN` column is rejected because Arrow-based readers cannot decode it; use `RLE` or `PLAIN` instead. `BIT_PACKED` is also rejected as a value encoding on write. Earlier versions wrote such files without complaint, and `parquet-tools` still reads them.
>
> A dictionary-encoded `FLOAT` or `DOUBLE` column keeps both `0` and `-0`. Up to v1.58.4, it stored whichever sign a row group's dictionary saw first for both, wherever `import`, `transcode`, `merge`, `split`, or `retype` wrote it.

### Geo Data Type Support

> [!WARNING]
> This is an experimental feature that still under development, functionalities may be changed in the future.

`parquet-tools` recognize `GEOGRAPHY` and `GEOMETRY` logical types:

```bash
$ parquet-tools schema --format go testdata/geospatial.parquet
type Parquet_go_root struct {
	Geometry  []byte `parquet:"name=Geometry, type=BYTE_ARRAY, logicaltype=GEOMETRY, encoding=PLAIN, compression=SNAPPY"`
	Geography []byte `parquet:"name=Geography, type=BYTE_ARRAY, logicaltype=GEOGRAPHY, encoding=PLAIN, compression=SNAPPY"`
}
```

#### GEOGRAPHY/GEOMETRY vs GeoParquet
`parquet-tool` support `GEOGRAPHY` and `GEOMETRY` logical types, these types were introduced in [Apache Parquet Format 2.11.0](https://github.com/apache/parquet-format/releases/tag/apache-parquet-format-2.11.0). However, `parquet-tools` does not support [GeoParquet format](https://geoparquet.org/) as it does not provide schema information in parquet file itself, those fields in GeoParquet format file are just `BYTE_ARRAY`.

#### Geospatial Format

`parquet-tools` support different output formats for `GEOGRAPHY` and `GEOMETRY` types:
* `geojson`: output in [GeoJSON](https://datatracker.ietf.org/doc/html/rfc7946) format
* `hex`: output raw data in hex format, plus crs/algorithm
* `base64`: output raw data in base64 format, plus crs/algorithm
* `hybrid`: output both `geojson` and `wkb_hex`, plus crs/algorithm

You can use `--geo-format` option to change format of `cat` command output, default is `geojson`.

```bash
$ parquet-tools cat --limit 1 testdata/geospatial.parquet
[{"Geography":{"geometry":{"coordinates":[0,0],"type":"Point"},"properties":{"algorithm":"SPHERICAL","crs":"OGC:CRS84"},"type":"Feature"},"Geometry":{"geometry":{"coordinates":[0,0],"type":"Point"},"properties":{"crs":"OGC:CRS84"},"type":"Feature"}}]

$ parquet-tools cat --limit 1 --geo-format geojson testdata/geospatial.parquet
[{"Geography":{"geometry":{"coordinates":[0,0],"type":"Point"},"properties":{"algorithm":"SPHERICAL","crs":"OGC:CRS84"},"type":"Feature"},"Geometry":{"geometry":{"coordinates":[0,0],"type":"Point"},"properties":{"crs":"OGC:CRS84"},"type":"Feature"}}]

$ parquet-tools cat --limit 1 --geo-format hex testdata/geospatial.parquet
[{"Geography":{"algorithm":"SPHERICAL","crs":"OGC:CRS84","wkb_hex":"010100000000000000000000000000000000000000"},"Geometry":{"crs":"OGC:CRS84","wkb_hex":"010100000000000000000000000000000000000000"}}]

$ parquet-tools cat --limit 1 --geo-format hybrid testdata/geospatial.parquet
[{"Geography":{"algorithm":"SPHERICAL","crs":"OGC:CRS84","geojson":{"coordinates":[0,0],"type":"Point"},"wkb_hex":"010100000000000000000000000000000000000000"},"Geometry":{"crs":"OGC:CRS84","geojson":{"coordinates":[0,0],"type":"Point"},"wkb_hex":"010100000000000000000000000000000000000000"}}]
```

`MinValue` and `MaxValue` of geospatial columns will be bounding box value if Geospatial Statistics presents, note that `MinValue` and `MaxValue` of underlying `BYTE_ARRAY` value do not make any sense to these columns.

```bash
$ parquet-tools meta testdata/geospatial.parquet
{"NumRowGroups":1,"RowGroups":[{"NumRows":10,"TotalByteSize":1774,"Columns":[{"PathInSchema":["Geometry"],"Type":"BYTE_ARRAY","LogicalType":"logicaltype=GEOMETRY","Encodings":["PLAIN","RLE"],"CompressedSize":422,"UncompressedSize":974,"NumValues":10,"NullCount":0,"MaxValue":[16,11],"MinValue":[-3,-8],"CompressionCodec":"SNAPPY"},{"PathInSchema":["Geography"],"Type":"BYTE_ARRAY","LogicalType":"logicaltype=GEOGRAPHY","Encodings":["PLAIN","RLE"],"CompressedSize":393,"UncompressedSize":800,"NumValues":10,"CompressionCodec":"SNAPPY"}]}]}
```

### Variant Data Type Support

The `VARIANT` logical type represents semi-structured data, similar to JSON but in a more efficient binary format. It was introduced in newer Parquet format versions to provide better performance for semi-structured data.

#### Physical Storage

Physically, a `VARIANT` field must be a group (struct) containing two required binary fields:
* `metadata`: `BYTE_ARRAY` containing the dictionary for the variant.
* `value`: `BYTE_ARRAY` containing the actual data.

#### Logical View

`parquet-tools` abstracts away the physical storage details to provide a convenient logical view of the data.

**Go Structs:**

`parquet-tools` generates `any` for `VARIANT` columns, or `*any` for an OPTIONAL one, allowing seamless decoding of the semi-structured data:

```go
type MyRecord struct {
	Data any `parquet:"name=Data, type=VARIANT, logicaltype=VARIANT"`
}
```

**JSON Schema:**

Similarly, in the JSON schema format, the internal `metadata` and `value` fields are suppressed:

```json
{
  "Tag": "name=Data, type=VARIANT, logicaltype=VARIANT"
}
```

A `VARIANT` column can be OPTIONAL, sit inside an optional group, or be the element of a LIST or the value of a MAP, and every command reads and writes it there. An absent group prints as `null`, even when it holds a `VARIANT`. `cat` also prints an absent `VARIANT` and one that encodes `null` alike, but the commands that rewrite a file keep the two apart, and `retype --variant-to-string` writes the second as the string `"null"`. Up to v1.58.4:

* `cat` and every other command that reads rows failed on a LIST or MAP of `VARIANT`.
* `import` failed on a `null` element in a LIST of `VARIANT`.
* `transcode`, `merge`, `split`, and `retype` failed to write an OPTIONAL `VARIANT`, unless `retype --variant-to-string` turned it into a string.
* An absent group holding a `VARIANT` printed as a present group whose `VARIANT` was `null`.

A `VARIANT` that is itself REPEATED, rather than the element of a LIST, fails to read. Up to v1.58.4, it printed wrong values.

#### Advanced: Fine-Grained Compression

When using the `any` type (Logical View), any encoding or compression settings applied to the field are inherited by both underlying `metadata` and `value` columns.

If you need granular control (e.g., using different compression codecs for `metadata` vs. `value`), you can define a custom struct that explicitly maps to the physical storage structure. Please refer to [this example](https://github.com/parquet-tools/parquet-go/blob/main/example/variant-fine-control/variant-fine-control.go) for more details.

#### Shredded VARIANT

"Shredding" is a technique where common paths within a `VARIANT` are extracted into separate columns to improve query performance and compression.

* **Reading**: `parquet-tools cat` and other read commands automatically support reading shredded variants. The tool will reconstruct the original semi-structured value from the shredded columns and the base variant column.
* **Writing**: Current version of `parquet-tools` (via `import`, `merge`, etc.) does not support writing shredded variants. It will always write the `VARIANT` data as a single base column containing the `metadata` and `value` fields.

### cat Command

`cat` command outputs data in parquet file, it supports JSON, JSONL, CSV, and TSV format. Since most parquet files are rather large, you can use `row-count` command to have a rough idea how many rows are there in the parquet file, then use `--skip`, `--limit` and `--sample-ratio` flags to reduce the output to a certain level, these flags can be used together.

There is a parameter that you probably will never touch: `--read-page-size` tells how many rows `parquet-tools` needs to read from the parquet file every time, you can play with it if you hit performance or resource problem.

#### Full Data Set

```bash
$ parquet-tools cat --format jsonl testdata/good.parquet
{"shoe_brand":"nike","shoe_name":"air_griffey"}
{"shoe_brand":"fila","shoe_name":"grant_hill_2"}
{"shoe_brand":"steph_curry","shoe_name":"curry7"}
```

> [!TIP]
> You can set `--fail-on-int96` option to fail `cat` command for parquet files that contain fields with INT96 type, which is [deprecated](https://issues.apache.org/jira/browse/PARQUET-323), default value for this option is `false` so you can still read INT96 type, but this behavior may change in the future.

```bash
$ parquet-tools cat --fail-on-int96 testdata/all-types.parquet
parquet-tools: error: field Int96 has type INT96 which is not supported
$ parquet-tools cat testdata/all-types.parquet
[{"Bool":true,"ByteArray":"ByteArray-0","Date":1640995200,...
```

#### Skip Rows

`--skip` is similar to OFFSET in SQL, `parquet-tools` will skip this many rows from the beginning of the parquet file before applying other logic.

```bash
$ parquet-tools cat --skip 2 --format jsonl testdata/good.parquet
{"shoe_brand":"steph_curry","shoe_name":"curry7"}
```

> [!CAUTION]
> `parquet-tools` will not report error if `--skip` is greater than total number of rows in parquet file.

```bash
$ parquet-tools cat --skip 20 testdata/good.parquet
[]
```

#### CSV/TSV Format

> [!WARNING]
> `parquet-tools` uses Go's encoding/csv library for CSV output. Since this library is [not fully compliant](https://pkg.go.dev/encoding/csv#pkg-overview) with the [RFC 4180](https://datatracker.ietf.org/doc/html/rfc4180) CSV standard, there's no guarantee that the resulting CSV file will be correctly interpreted by other data analysis tools, especially those written in different programming languages. There is no wide-accepted TSV standard so it may have more compatibility problems.

```bash
$ parquet-tools cat -f csv testdata/good.parquet
shoe_brand,shoe_name
nike,air_griffey
fila,grant_hill_2
steph_curry,curry7
```

> [!CAUTION]
> `nil` values will be presented as empty string:

```bash
$ parquet-tools cat -f csv --limit 2 testdata/int96-nil-min-max.parquet
Utf8,Int96
UTF8-0,
UTF8-1,
```

By default CSV and TSV output contains a header line with field names, you can use `--no-header` option to remove it from output.

```bash
$ parquet-tools cat -f csv --no-header testdata/good.parquet
nike,air_griffey
fila,grant_hill_2
steph_curry,curry7
```

> [!IMPORTANT]
> CSV and TSV do not support parquet files with complex schema:

```bash
$ parquet-tools cat -f csv testdata/all-types.parquet
parquet-tools: error: field [Map] is not scalar type, cannot output in csv format
```

#### Limit Number of Rows

`--limit` is similar to LIMIT in SQL, or `head` in Linux shell, `parquet-tools` will stop running after outputting this many rows.

```bash
$ parquet-tools cat --limit 2 testdata/good.parquet
[{"shoe_brand":"nike","shoe_name":"air_griffey"},{"shoe_brand":"fila","shoe_name":"grant_hill_2"}]
```

#### Sampling

`--sample-ratio` enables sampling, the ratio is a number between 0.0 and 1.0 inclusively. `1.0` means output everything in the parquet file, while `0.0` means nothing. If you want to have 1 row out of every 10 rows, use `0.1`.

> [!CAUTION]
> This feature picks rows in parquet file randomly, so only `0.0` and `1.0` will output deterministic result, all other ratio may generate data set less or more than you want.

```bash
$ parquet-tools cat --sample-ratio 0.34 testdata/good.parquet
[{"shoe_brand":"nike","shoe_name":"air_griffey"}]
$ parquet-tools cat --sample-ratio 0.34 testdata/good.parquet
[]
$ parquet-tools cat --sample-ratio 0.34 testdata/good.parquet
[{"shoe_brand":"steph_curry","shoe_name":"curry7"}]
$ parquet-tools cat --sample-ratio 0.34 testdata/good.parquet
[{"shoe_brand":"nike","shoe_name":"air_griffey"},{"shoe_brand":"fila","shoe_name":"grant_hill_2"}]
$ parquet-tools cat --sample-ratio 0.34 testdata/good.parquet
[{"shoe_brand":"fila","shoe_name":"grant_hill_2"}]
$ parquet-tools cat --sample-ratio 1.0 testdata/good.parquet
[{"shoe_brand":"nike","shoe_name":"air_griffey"},{"shoe_brand":"fila","shoe_name":"grant_hill_2"},{"shoe_brand":"steph_curry","shoe_name":"curry7"}]
$ parquet-tools cat --sample-ratio 0.0 testdata/good.parquet
[]
```

#### Compound Rule

`--skip`, `--limit` and `--sample-ratio` can be used together to achieve certain goals, for example, to get the 3rd row from the parquet file:

```bash
$ parquet-tools cat --skip 2 --limit 1 testdata/good.parquet
[{"shoe_brand":"steph_curry","shoe_name":"curry7"}]
```

The implementation of compound rule is:
* skip rows first, without taking sample ratio into consideration
* output rows based on sample ratio by using random number generator
* once output reaches limit, stop

#### Output Format

> [!CAUTION]
> Since almost all JSON libraries load full JSON into memory to parse and process, it will lead to memory pressure if you dump a huge amount of data. `cat` uses a hack to output data row by row so it will not hit this problem, but downstream facilities may not be able to handle the output.

```bash
$ parquet-tools cat testdata/good.parquet
[{"shoe_brand":"nike","shoe_name":"air_griffey"},{"shoe_brand":"fila","shoe_name":"grant_hill_2"},{"shoe_brand":"steph_curry","shoe_name":"curry7"}]
```

`cat` also supports [line delimited JSON streaming format](https://en.wikipedia.org/wiki/JSON_streaming#Line-delimited_JSON_2) by specifying `--format jsonl`, allows readers of the output to process in a streaming manner, which will greatly reduce the memory footprint. Note that there is always a newline by end of the output.

> [!TIP]
> If you want to filter data, use JSONL format output and pipe to `jq`.

```bash
$ parquet-tools cat --format jsonl testdata/good.parquet
{"shoe_brand":"nike","shoe_name":"air_griffey"}
{"shoe_brand":"fila","shoe_name":"grant_hill_2"}
{"shoe_brand":"steph_curry","shoe_name":"curry7"}
```

You can read data line by line and parse every single line as a JSON object if you do not have a toolchain to process JSONL format.

If you do not care about order of records, you can use `--concurrent` which will launch multiple encoders (up to number of CPUs) to boost output speed, but does not maintain original order from the parquet file.

```bash
$ parquet-tools cat -f jsonl --concurrent testdata/good.parquet
{"shoe_brand":"fila","shoe_name":"grant_hill_2"}
{"shoe_brand":"nike","shoe_name":"air_griffey"}
{"shoe_brand":"steph_curry","shoe_name":"curry7"}
$ parquet-tools cat -f jsonl --concurrent testdata/good.parquet
{"shoe_brand":"nike","shoe_name":"air_griffey"}
{"shoe_brand":"fila","shoe_name":"grant_hill_2"}
{"shoe_brand":"steph_curry","shoe_name":"curry7"}
```

#### Value Modes

`cat` uses a compact JSON object as the property name for a struct MAP key in both value modes. For example, the key string `{"x":1,"y":2}` replaces `map[x:1 y:2]`. `import` reads this property name back into the struct fields when given the same schema.

Both `cat` and `import` accept `--value-mode interpreted|raw`, defaulting to `interpreted`. Interpreted mode uses the human-readable logical formats described below. Raw mode uses the physical representation of each leaf column:

* Byte-backed values, including `INT96`, `UUID`, `FLOAT16`, byte-backed `DECIMAL`, `GEOMETRY`, `GEOGRAPHY`, and `BSON`, use base64 strings.
* Numeric columns use their underlying numbers. For example, an `INT64` decimal with scale 2 renders as `123` instead of `1.23`, and dates and timestamps use their stored day or tick counts. Unsigned 32/64-bit annotations may render negative physical integers.
* `STRING`, `UTF8`, `JSON`, and `ENUM` columns remain plain text, even if their contents look like base64. Booleans remain booleans.

Lists and maps retain their structure; their leaf values use the selected mode. `VARIANT` groups retain their decoded JSON representation. Raw mode bypasses `--geo-format` and exposes physical `UNKNOWN` values without requiring `--raw-unknown`.

Use the same mode when exporting and importing. This example preserves the WKB bytes of geospatial columns:

```bash
$ parquet-tools schema --format json testdata/geospatial.parquet > /tmp/geospatial.schema.json
$ parquet-tools cat --format json --value-mode raw testdata/geospatial.parquet > /tmp/geospatial.raw.json
$ parquet-tools import --format json --value-mode raw --source /tmp/geospatial.raw.json --schema /tmp/geospatial.schema.json /tmp/geospatial.roundtrip.parquet
```

The option applies to JSON, JSONL, and CSV imports and all `cat` output formats. CSV/TSV still require scalar columns; raw geospatial values are scalar base64 strings. Non-finite `FLOAT` and `DOUBLE` values retain their quoted JSON spellings in raw mode.

#### Non-finite Floating Point Values

JSON numbers cannot express `NaN` or infinities, so `FLOAT`, `DOUBLE`, and `FLOAT16` values that hold one come out as the quoted strings `"NaN"`, `"Infinity"`, and `"-Infinity"` in JSON and JSONL output. This applies to `meta` and `inspect` too, where the same values show up in column statistics and column indexes. Finite values are untouched. CSV/TSV output spells them the same way, just unquoted like every other CSV field.

```bash
$ parquet-tools cat --format jsonl testdata/non-finite.parquet
{"dbl":"NaN","flt":"NaN","half":"NaN","list":["NaN",1.5],"nested":{"inner":"NaN"},"opt_dbl":null,"rep":["NaN"],"scores":{"a":"NaN"}}
{"dbl":"Infinity","flt":"Infinity","half":"Infinity","list":["Infinity"],"nested":{"inner":"Infinity"},"opt_dbl":"Infinity","rep":["Infinity","-Infinity"],"scores":{"b":"Infinity"}}
{"dbl":"-Infinity","flt":"-Infinity","half":"-Infinity","list":["-Infinity"],"nested":{"inner":"-Infinity"},"opt_dbl":"-Infinity","rep":["-Infinity"],"scores":{"c":"-Infinity"}}
{"dbl":3.25,"flt":1.5,"half":1.5,"list":[2.5],"nested":{"inner":9.5},"opt_dbl":3.25,"rep":[9.5],"scores":{"d":4.5}}
```

`import` accepts those same strings, so the output round-trips back into a parquet file. `NaN`, `Inf`, and `Infinity` are accepted case-insensitively; the infinity spellings may include a leading `+` or `-`. Bare `NaN`/`Infinity` literals are rejected because they are not valid JSON.

> [!NOTE]
> A JSON consumer sees a string rather than a number for those rows. Use CSV/TSV output if you need the values unquoted.
>
> Writers that follow the Parquet spec leave `NaN` out of column statistics, so `meta` and `inspect` usually show an infinity rather than `NaN` as a min/max even when the column contains one.

#### UNKNOWN Logical Type

The [Parquet UNKNOWN logical type](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#unknown-null) marks a column as always-null regardless of the physical values stored in the file. By default, `cat` honors the spec and outputs `null` for every value in such a column.

If you need to inspect the raw physical value actually written into the file (useful when debugging non-conformant writers), pass `--raw-unknown`:

```bash
$ parquet-tools cat --format jsonl testdata/unknown-type.parquet
{"id":1,"name":"alice","unknown_col":null}
{"id":2,"name":"bob","unknown_col":null}
{"id":3,"name":"charlie","unknown_col":null}
$ parquet-tools cat --format jsonl --raw-unknown testdata/unknown-type.parquet
{"id":1,"name":"alice","unknown_col":null}
{"id":2,"name":"bob","unknown_col":null}
{"id":3,"name":"charlie","unknown_col":30}
```

### import Command

`import` command creates a parquet file based on data in other formats. The target file can be on local file system or cloud storage object like S3, you need to have permission to write to target location. Existing file or cloud storage object will be overwritten.

The command takes 3 parameters, `--source` tells which file (file system only) to load source data, `--format` tells the format of the source data file, it can be `json`, `jsonl` or `csv`, `--schema` points to the file that holds schema. Optionally, you can use `--compression` to specify the default compression codec for columns without a schema-level compression codec; the default is "SNAPPY". See [Compression Codecs](#compression-codecs) for available options. `--compression-level` sets file-level codec-specific compression levels; see [Compression Levels](#compression-levels). You can also use `--data-page-version` to specify the data page format version, see [Data Page Version](#data-page-version) for details. Writer encryption flags are described in [Writing Encrypted Parquet Files](#writing-encrypted-parquet-files). If CSV file contains a header line, you can use `--skip-header` to skip the first line of CSV file.

Each source data file format has its own dedicated schema format:

* CSV: you can refer to [sample in this repo](https://github.com/hangxie/parquet-tools/blob/main/testdata/csv.schema).
* JSON: you can refer to [sample in this repo](https://github.com/hangxie/parquet-tools/blob/main/testdata/json.schema).
* JSONL: use the same schema as JSON format.

With the default `--value-mode interpreted`, values in CSV and JSON/JSONL are expected to use human-readable formats, matching `cat` output and following their converted or logical types. For physical values, use [`--value-mode raw`](#value-modes) on both commands.

| Type                               | Format                | Examples                               |
| ---------------------------------- | --------------------- | -------------------------------------- |
| DATE                               | YYYY-MM-DD            | "2024-01-15"                           |
| TIME (MILLIS/MICROS/NANOS)         | HH:MM:SS.nnnnnnnnn    | "10:30:45.123456789"                   |
| TIMESTAMP (MILLIS/MICROS/NANOS)    | RFC3339Nano           | "2024-01-15T10:30:00.123456789Z"       |
| INT96                              | RFC3339Nano           | "2024-01-15T10:30:00.123456789Z"       |
| INTERVAL                           | X mon Y day Z.zzz sec | "2 mon 15 day 7200.000 sec"            |
| INT (8/16/32/64, signed/unsigned)  | Integer value         | 42, -128, 65535                        |
| FLOAT / FLOAT16 / DOUBLE / DECIMAL | Float value           | 3.14, 2.718281828                      |
| UTF8 / STRING / ENUM               | Plain string          | "hello world"                          |
| UUID                               | Standard UUID         | "550e8400-e29b-41d4-a716-446655440000" |
| BYTE_ARRAY / FIXED_LEN_BYTE_ARRAY  | Base64 encoded        | "SGVsbG8gV29ybGQ="                     |
| BOOLEAN                            | true / false          | true, false                            |
| VARIANT                            | JSON object           | {"foo": "bar", "baz": 42}              |

> [!NOTE]
> For `VARIANT` type, see [Variant Data Type Support](#variant-data-type-support) for more details on the required structure.

A `TIMESTAMP` column with `isAdjustedToUTC=false` holds local wall-clock time. `cat`, `meta`, and `inspect` print it without a zone, such as `2024-01-15T10:30:00.123`, and `import` accepts that form. An offset or `Z` in the input is dropped, keeping the wall-clock fields: `2024-01-15T10:30:00-07:00` is stored as `2024-01-15T10:30:00.000`. A UTC-adjusted column converts the same input to `2024-01-15T17:30:00.000Z`, and takes input without a zone as UTC. Up to v1.58.3, local timestamps printed with a trailing `Z`, `import` converted an offset to UTC before storing it, and input without a zone failed. MILLIS and MICROS values outside 1678 through 2262 also printed as wrapped dates. v1.58.4 still rejected input without a zone for a UTC-adjusted column.

A schema tag that names only a legacy converted type, `convertedtype=TIMESTAMP_MILLIS`, `TIMESTAMP_MICROS`, `TIME_MILLIS`, or `TIME_MICROS`, writes a UTC-adjusted column, as the Parquet specification defines those types. Add `isadjustedtoutc=false` for a local one. `transcode`, `merge`, `split`, and `retype` likewise keep a column that an older writer annotated by converted type alone UTC-adjusted. Up to v1.58.4, such a tag wrote a local column, and those commands turned the column's UTC timestamps into local ones.

`import` accepts timestamp text for years `0000` through `9999` only. MILLIS and MICROS columns can hold dates outside that range, and `cat` prints them, but to import one, give the tick count in the column's unit instead, such as `"253402300800000"` for `10000-01-01T00:00:00.000Z` in a MILLIS column.

In interpreted mode, JSON and JSONL input must use unquoted numbers for integer columns: `{"intvalue":123}` is accepted, while `{"intvalue":"123"}` fails with a `column takes a JSON number` error. Go's `encoding/json` can accept a quoted number into `json.Number` or an integer field with the `,string` tag, but `parquet-tools import` does not support that coercion. CSV integer fields use plain text, such as `123`.

JSON and JSONL property names must spell a field's name exactly. For a field named `name`, `{"Name":"a"}` is an unknown property, which `import` ignores. A property repeated in one object keeps its last value, so `{"name":"a","name":"b"}` writes `b`. Up to v1.58.6, a property whose name differed only in the case of its first letter filled the field, and a row giving two such properties in one object failed the import. Rename such properties, or the schema's fields, before importing.

The `INTERVAL` text form in the table above is supported in CSV, JSON, and JSONL imports.

`UUID`, `FLOAT16`, and `INTERVAL` have their column width fixed by the Parquet specification at 16, 2, and 12 bytes. A schema entry for one of them may leave `length` out and get the fixed width filled in; declaring any other width, `length=0` included, fails the import.

In interpreted mode, a `UUID` value has to be one of the textual forms below. Any other input, raw 16-byte binary included, fails the import with a `parse UUID` error rather than being written as the bytes of the string itself. In raw mode, supply the base64 encoding of the 16 bytes.

| Form | Example |
| --- | --- |
| Canonical dashed | `550e8400-e29b-41d4-a716-446655440000` |
| Undashed hex | `550e8400e29b41d4a716446655440000` |
| Braced | `{550e8400-e29b-41d4-a716-446655440000}` |
| URN | `urn:uuid:550e8400-e29b-41d4-a716-446655440000` |

#### Import from CSV

```bash
$ parquet-tools import -f csv -s testdata/csv.source -m testdata/csv.schema /tmp/csv.parquet
$ parquet-tools row-count /tmp/csv.parquet
10
```

Each row must have one field per schema column, or the import fails and names both counts, such as `CSV row field count: got 1, want 2`. Up to v1.58.4, `import` panicked when every row had too many fields, and failed only after reading every row when each had too few.

#### Import from JSON

```bash
$ parquet-tools import -f json -s testdata/json.source -m testdata/json.schema -z GZIP /tmp/json.parquet
$ parquet-tools row-count /tmp/json.parquet
1
```

> [!TIP]
> JSON format allows only a single record to be imported, if you want to import multiple records, use JSONL as source format.

#### Import from JSONL

JSONL is [line-delimited JSON streaming format](https://en.wikipedia.org/wiki/JSON_streaming#Line-delimited_JSON), use JSONL if you want to load multiple JSON objects into parquet.
JSONL records may be up to 16 MiB by default, excluding the line delimiter. Use `--jsonl-max-line-size` to set a different limit in bytes; import fails with an error if a record exceeds the limit.

```bash
$ parquet-tools import -f jsonl -s testdata/jsonl.source -m testdata/jsonl.schema /tmp/jsonl.parquet
$ parquet-tools row-count /tmp/jsonl.parquet
10
```

### inspect Command

`inspect` command provides detailed internal structure inspection of Parquet files at four different levels: file, row group, column chunk, and page. This is useful for debugging, understanding file organization, and analyzing storage efficiency. All output is in JSON format for easy parsing.

The inspect command has hierarchical levels:
1. **File Level** - Overview of the entire file (default)
2. **Row Group Level** - Details of a specific row group (use `--row-group INDEX`)
3. **Column Chunk Level** - Details of a column within a row group (use `--row-group INDEX --column-chunk INDEX`)
4. **Page Level** - Details and actual values from a specific page (use `--row-group INDEX --column-chunk INDEX --page INDEX`)

#### Inspect File Level

File level inspection shows basic metadata about the parquet file including version, number of row groups, total rows, and compression information:

```bash
$ parquet-tools inspect testdata/good.parquet | jq '.fileInfo'
{"compressedSize":588,"createdBy":"github.com/hangxie/parquet-go v2 latest","numRowGroups":1,"totalRows":3,"uncompressedSize":438,"version":2}
```

#### Inspect Row Group Level

Row group level inspection shows details of all column chunks within a specific row group, including encodings, compression ratios, and statistics:

```bash
$ parquet-tools inspect testdata/good.parquet --row-group 0 | jq '.rowGroup'
{"index":0,"numColumns":2,"numRows":3,"totalByteSize":438}
```

#### Inspect Column Chunk Level

Column chunk level inspection shows all pages within a column chunk, including page types, sizes, and encodings:

When present, the `columnIndex` object includes the boundary order and decoded per-page bounds, while `offsetIndex.pageLocations` identifies each data page's file position, compressed size, and first row.

Bloom filters appear as `bloomFilterOffset` and `bloomFilterLength`; see [Bloom Filter Sizes](#bloom-filter-sizes) for what that length measures.

```bash
$ parquet-tools inspect testdata/good.parquet --row-group 0 --column-chunk 0 | jq '.columnChunk | {pathInSchema, boundaryOrder: .columnIndex.boundaryOrder, pageLocations: .offsetIndex.pageLocations}'
{"pathInSchema":["shoe_brand"],"boundaryOrder":"UNORDERED","pageLocations":[{"compressedPageSize":78,"firstRowIndex":0,"offset":4},{"compressedPageSize":78,"firstRowIndex":1,"offset":82},{"compressedPageSize":113,"firstRowIndex":2,"offset":160}]}
```

For column chunks with dictionary encoding, you'll also see dictionary page information:

```bash
$ parquet-tools inspect testdata/dict-page.parquet --row-group 0 --column-chunk 0 | jq '.pages[] | {index, type, encoding}'
{"index":0,"type":"DICTIONARY_PAGE","encoding":"PLAIN"}
{"index":1,"type":"DATA_PAGE","encoding":"RLE_DICTIONARY"}
{"index":2,"type":"DATA_PAGE","encoding":"RLE_DICTIONARY"}
{"index":3,"type":"DATA_PAGE","encoding":"RLE_DICTIONARY"}
```

If the column chunk is broken, the command prints the pages it could read, as stored in the file, then reports what is wrong and exits with an error:

```bash
$ parquet-tools inspect testdata/ARROW-RS-GH-6229-LEVELS.parquet --row-group 0 --column-chunk 0 | jq '.pages[] | {index, type, numValues}'
{"index":0,"type":"DICTIONARY_PAGE","numValues":0}
{"index":1,"type":"DATA_PAGE","numValues":21}
parquet-tools: error: failed to read pages: failed to read page headers: column outer.list.item.c, row group 0, page at offset 19: page has 21 values, column chunk has 1 of 1 left
```

#### Inspect Page Level

Page level inspection shows the actual decoded values from a specific page. This is the most detailed level and is useful for debugging data issues:

```bash
$ parquet-tools inspect testdata/good.parquet --row-group 0 --column-chunk 0 --page 0
{"page":{"index":0,"offset":4,"type":"DATA_PAGE","compressedSize":33,"uncompressedSize":8,"numValues":1,"encoding":"PLAIN","definitionLevelEncoding":"RLE","repetitionLevelEncoding":"RLE","statistics":{"isMaxValueExact":true,"isMinValueExact":true,"maxValue":"nike","minValue":"nike","nullCount":0}},"values":["nike"]}
```

For dictionary pages, the values show the dictionary entries:

```bash
$ parquet-tools inspect testdata/dict-page.parquet --row-group 0 --column-chunk 0 --page 0
{"page":{"index":0,"offset":4,"type":"DICTIONARY_PAGE","compressedSize":53,"uncompressedSize":28,"numValues":3,"encoding":"PLAIN"},"values":["nike","adidas","reebok"]}
```

Only the rows the page covers are decoded, which keeps page inspection cheap on large or remote files. The page's row range comes from the offset index, or from its value count when the column has no repeated field in its path. With an offset index the earlier pages are seeked past without being fetched; without one they may still be read to find where the rows start. When neither source gives a row range — a repeated column in a file written without a page index — the target row group is read and the page is cut out of it. Other row groups are skipped from metadata alone in every case.

#### Inspect Encryption

When reading an encrypted file with all required keys, `inspect` includes encryption metadata alongside regular output:

* `footerKeyMetadata` (in `fileInfo`): the raw `key_metadata` binary blob for the footer key, displayed as base64 — present for PARE (encrypted-footer) files and PAR1 files whose footer is signed with a separate key.
* `encryptionMode` (per column chunk): `"FOOTER_KEY"` if the column is encrypted with the footer key, or `"COLUMN_KEY"` if it has its own key.
* `keyMetadata` (per column chunk): the raw `key_metadata` binary blob for that column's encryption key, displayed as base64, when `encryptionMode` is `"COLUMN_KEY"`.

```bash
$ parquet-tools inspect \
    --footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --column-key double_field=MTIzNDU2Nzg5MDEyMzQ1MA== \
    --column-key float_field=MTIzNDU2Nzg5MDEyMzQ1MQ== \
    encrypted-columns.parquet
{"fileInfo":{"compressedSize":3129,...,"footerKeyMetadata":"a2Y=","numRowGroups":1,...},"rowGroups":[...]}
```

At row-group level, encrypted columns show their `encryptionMode` and, for column-key encryption, their `keyMetadata`:

```bash
$ parquet-tools inspect \
    --footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --column-key double_field=MTIzNDU2Nzg5MDEyMzQ1MA== \
    --column-key float_field=MTIzNDU2Nzg5MDEyMzQ1MQ== \
    --row-group 0 \
    encrypted-columns.parquet
{"columnChunks":[...{"encryptionMode":"COLUMN_KEY","keyMetadata":"a2My","pathInSchema":["float_field"],...},{"encryptionMode":"COLUMN_KEY","keyMetadata":"a2Mx","pathInSchema":["double_field"],...},...],"rowGroup":{...}}
```

> [!NOTE]
> Column-chunk level inspection (showing page headers) also works on encrypted columns when the corresponding key is supplied — page headers are transparently decrypted using the configured `--footer-key` or `--column-key`. Without the key for that column, the request fails with `decryption key required for column <name>`.

> [!NOTE]
> Page level inspection of an encrypted column shows the values of a data or dictionary page when its key is supplied. Up to v1.58.5, `--page` on a dictionary page of an encrypted column reported `dictionary page inspection is not supported for encrypted columns`.

> [!TIP]
> Use `inspect` to:
> - Debug why a file is larger than expected
> - Understand compression efficiency
> - Verify dictionary encoding is being used
> - Examine statistics for query optimization
> - Debug data type issues
> - Analyze page sizes and organization

> [!NOTE]
> The `inspect` command is read-only and downloads only the necessary data from remote locations (S3, GCS, etc.), similar to other read commands.

### merge Command

`merge` combines Parquet files with the same schema. Root names may differ. A legacy LIST or MAP field is compatible with the same field carrying an additional matching logical annotation. All source files and target file can be from and to different storage locations.

```bash
$ parquet-tools merge -s testdata/good.parquet,testdata/good.parquet /tmp/doubled.parquet
$ parquet-tools cat -f jsonl testdata/good.parquet
{"shoe_brand":"nike","shoe_name":"air_griffey"}
{"shoe_brand":"fila","shoe_name":"grant_hill_2"}
{"shoe_brand":"steph_curry","shoe_name":"curry7"}
$ parquet-tools cat -f jsonl /tmp/doubled.parquet
{"shoe_brand":"nike","shoe_name":"air_griffey"}
{"shoe_brand":"nike","shoe_name":"air_griffey"}
{"shoe_brand":"fila","shoe_name":"grant_hill_2"}
{"shoe_brand":"steph_curry","shoe_name":"curry7"}
{"shoe_brand":"fila","shoe_name":"grant_hill_2"}
{"shoe_brand":"steph_curry","shoe_name":"curry7"}

$ parquet-tools merge -s testdata/top-level-tag1.parquet -s testdata/top-level-tag2.parquet /tmp/merged.parquet
$ parquet-tools row-count /tmp/merged.parquet
6
```

`--read-page-size` configures how many rows will be read from source files and written to the target file each time. `merge` preserves source schema writer directives such as column compression where possible; use `transcode` when you need to change compression, compression levels, data page version, page size, or row group size. Other read options like `--http-multiple-connection`, `--http-ignore-tls-error`, `--http-extra-headers`, `--object-version`, and `--anonymous` can still be used, but since they are applied to all source files, some of them may not make sense, eg `--object-version`.

When `--concurrent` option is specified, the merge command will read input files in parallel (up to number of CPUs), this can bring performance gain between 5% and 10%, trade-off is that the order of records in the result parquet file will not be strictly in the order of input files.

You can set `--fail-on-int96` option to fail `merge` command for parquet files that contain fields with INT96 type, which is [deprecated](https://issues.apache.org/jira/browse/PARQUET-323), default value for this option is `false` so you can still read INT96 type, but this behavior may change in the future.


### meta Command

`meta` command shows meta data of every row group in a parquet file.

In addition to decoded values, `meta` reports footer-level, row-group, column-chunk, encoding, size-statistics, geospatial-statistics, and bound-exactness fields. It reports index locations and lengths; use `inspect --row-group INDEX --column-chunk INDEX` to read the column-index and offset-index payloads themselves.

> [!TIP]
> `PathInSchema` uses field name from parquet file, same as `cat` command.

A row group's column chunks follow the schema's leaves in order, so every command reads each chunk as the leaf at its position, and `meta` reports it under that leaf's path, even when the path the chunk stores is corrupt or names another column. Up to v1.58.3, a corrupt stored path failed `meta`, `cat`, `split`, `merge`, `transcode`, `retype`, and `inspect --page`, and two swapped paths printed each column's values under the other's name.

A column whose physical type the format does not define shows as `<UNSET>`. `meta`, `inspect`, `schema`, `size`, and `row-count` work on such a file, while `inspect --page` on that column fails, and so do the commands that read rows: `cat`, `split`, `merge`, `transcode`, and `retype`.

`meta`, `size`, `row-count`, and `inspect` at the file and row group levels also work on a file with a broken column. That includes a column chunk that is invalid, such as one whose compressed size is 0, and a column whose `DECIMAL`, `INTEGER`, or `FIXED_LEN_BYTE_ARRAY` parameters are invalid, such as `DECIMAL` with precision 0. `schema` works as long as each column's first data page header can be read, or with `--skip-page-encoding`. Commands that read rows fail.

An annotation that does not suit its column's physical type, such as `UUID` on 8 bytes, is ignored when `cat` prints the values, as the [Parquet specification](https://github.com/apache/parquet-format/blob/master/LogicalTypes.md#unsupported-logical-types) asks of readers. `schema` and `meta` still show it as stored. Up to v1.58.6, `cat` failed on `UUID`, `FLOAT16`, `INTERVAL`, `GEOMETRY`, and `BSON` columns like this.

Use `--skip-page-encoding` to skip reading page encoding information. This can speed up the command for remote files as it avoids reading page headers for each column.

#### Show Meta Data

```bash
$ parquet-tools meta testdata/good.parquet | jq '{Version, NumRows, NumRowGroups}'
{"Version":2,"NumRows":3,"NumRowGroups":1}
```

> [!NOTE]
> MinValue, MaxValue, NullCount and DistinctCount are optional, if they do not show up in output then it means parquet file does not have that section. `parquet-tools` writes DistinctCount for a column chunk whose data pages are all dictionary encoded, except for the types listed under [Control Statistics](#control-statistics).

You can set `--fail-on-int96` option to fail `meta` command for parquet files that contain fields with INT96 type, which is [deprecated](https://issues.apache.org/jira/browse/PARQUET-323), default value for this option is `false` so you can still read INT96 type, but this behavior may change in the future.

```bash
$ parquet-tools meta testdata/int96-nil-min-max.parquet
{"NumRowGroups":1,"RowGroups":[{"NumRows":10,"TotalByteSize":402,"Columns":[{"PathInSchema":["Utf8"],"Type":"BYTE_ARRAY","ConvertedType":"convertedtype=UTF8","LogicalType":"logicaltype=STRING","Encodings":["PLAIN","RLE","RLE_DICTIONARY"],"CompressedSize":295,"UncompressedSize":294,"NumValues":10,"NullCount":0,"DistinctCount":10,"MaxValue":"UTF8-9","MinValue":"UTF8-0","CompressionCodec":"ZSTD"},{"PathInSchema":["Int96"],"Type":"INT96","Encodings":["PLAIN","RLE"],"CompressedSize":160,"UncompressedSize":108,"NumValues":10,"NullCount":10,"CompressionCodec":"ZSTD"}]}]}
$ parquet-tools meta --fail-on-int96 testdata/int96-nil-min-max.parquet
parquet-tools: error: field Int96 has type INT96 which is not supported
```

#### Bloom Filter Sizes

A column chunk that carries a bloom filter reports `BloomFilterOffset`, and `BloomFilterLength` when the writer recorded one. `inspect` reports the same pair as `bloomFilterOffset` and `bloomFilterLength` in its row group and column chunk levels.

```bash
$ parquet-tools meta testdata/bloom-filter.parquet | jq -c '.RowGroups[0].Columns[0] | {PathInSchema, BloomFilterOffset, BloomFilterLength}'
{"PathInSchema":["ID"],"BloomFilterOffset":673,"BloomFilterLength":1040}
```

> [!NOTE]
> `BloomFilterLength` measures the whole stored filter, not the bitset alone. A Thrift-encoded `BloomFilterHeader` precedes the bitset on disk, and an encrypted column adds AES-GCM framing around both, so the number is larger than the filter you configured — the 1024-byte bitset above is stored in 1040 bytes, and the same 1024-byte bitset in an encrypted column takes 1104.
>
> That overhead is not a fixed amount to subtract. Use `schema` for the bitset size itself, whose `bloomfiltersize` tag is in bitset bytes.
>
> `BloomFilterLength` is optional in the Parquet format, so a writer that omits it leaves the filter reported by `BloomFilterOffset` alone, with no length field at all. Both fields come from the chunk in the row group being reported, so a writer that sizes filters per row group, such as parquet-mr, shows a different length in each.

`schema` reports the filter as a writer directive rather than as file state, so `bloomfiltersize` is the bitset size the `bloomfilter`/`bloomfiltersize` tags configure. Sizing it reads the filter header, which an encrypted column yields only to a key you supply. Without that key the column keeps `bloomfilter=true` and drops `bloomfiltersize` rather than failing the command:

```bash
$ parquet-tools schema --format go testdata/encrypted-bloom-filter.parquet | grep -E 'ID|Footer'
	ID     int64   `parquet:"name=ID, type=INT64, compression=SNAPPY, bloomfilter=true"`
	Footer float64 `parquet:"name=Footer, type=DOUBLE, compression=SNAPPY, bloomfilter=true"`
```

Supplying the keys sizes them, so `transcode` carries the configured size over instead of replacing it with the writer default.

#### Meta Encryption

When reading an encrypted file with all required keys, `meta` shows encryption metadata alongside regular column metadata:

* `FooterKeyMetadata` (top-level): the raw `key_metadata` binary blob for the footer key, displayed as base64 — present for PARE (encrypted-footer) files and PAR1 files whose footer is signed with a separate key.
* `EncryptionMode` (per column): `"FOOTER_KEY"` if the column is encrypted with the footer key, or `"COLUMN_KEY"` if it has its own key.
* `KeyMetadata` (per column): the raw `key_metadata` binary blob for that column's encryption key, displayed as base64, when `EncryptionMode` is `"COLUMN_KEY"`.

```bash
$ parquet-tools meta \
    --footer-key MDEyMzQ1Njc4OTAxMjM0NQ== \
    --column-key double_field=MTIzNDU2Nzg5MDEyMzQ1MA== \
    --column-key float_field=MTIzNDU2Nzg5MDEyMzQ1MQ== \
    encrypted-columns.parquet
{"NumRowGroups":1,"FooterKeyMetadata":"a2Y=","RowGroups":[{"NumRows":50,...,"Columns":[...{"PathInSchema":["float_field"],...,"EncryptionMode":"COLUMN_KEY","KeyMetadata":"a2My"},...]}]}
```

#### Discovering KMS Key IDs

Parquet encryption stores a `key_metadata` blob alongside each encrypted key. The Parquet spec defines this field as opaque binary data with no prescribed format or encoding — its contents are entirely implementation-defined. `parquet-tools` displays the raw bytes as base64.

KMS-based workflows (e.g., Apache Arrow, Spark) conventionally store a JSON payload in this field, using base64 within that JSON for any binary sub-fields (such as wrapped key material). This is an ecosystem convention, not a specification requirement; other writers may store a plain key ID, an encrypted DEK, or any other binary payload.

To read `key_metadata` without providing any decryption keys, use `--show-key-metadata`:

```bash
$ parquet-tools meta --show-key-metadata encrypted-columns.parquet
{"FooterKeyMetadata":"a2Y=","Columns":[{"PathInSchema":["float_field"],"EncryptionMode":"COLUMN_KEY","KeyMetadata":"a2My"},{"PathInSchema":["double_field"],"EncryptionMode":"COLUMN_KEY","KeyMetadata":"a2Mx"}]}

$ parquet-tools meta --show-key-metadata encrypted-footer.parquet
{"FooterKeyMetadata":"a2Y="}
```

The command returns an error if the file is not encrypted.

### retype Command

`retype` command changes the data type of columns in a parquet file. It supports several type conversions to improve compatibility with tools that don't support certain Parquet types.

**Supported conversions:**
* `--int96-to-timestamp` - Convert INT96 columns to INT64 with TIMESTAMP_NANOS logical type
* `--bson-to-string` - Convert BSON columns to plain strings (JSON encoded)
* `--variant-to-string` - Convert VARIANT columns to plain strings (JSON encoded)
* `--uuid-to-string` - Convert UUID columns to plain strings
* `--repeated-to-list` - Convert legacy "repeated primitive" columns to standard 3-level LIST structure
* `--geo-to-binary` - Remove GEOGRAPHY and GEOMETRY logical types (keep as plain BYTE_ARRAY)
* `--json-to-string` - Remove JSON logical type from columns (keep as plain BYTE_ARRAY)
* `--float16-to-float32` - Convert FLOAT16 columns to FLOAT32

> [!NOTE]
> These options convert all matching fields in the parquet file; there is currently no way to select particular fields for conversion. Map keys and values are converted independently, each when its own type matches; if two keys of one map would become equal after conversion (e.g. FLOAT16 `+0` and `-0`) or a key would become NaN, `retype` stops with an error instead of dropping an entry.

> [!TIP]
> The `retype` command preserves the original column-level encoding and compression settings from the source file by default. If you need to change compression codecs, compression levels, data page version, page size, row group size, or encodings while retyping, use the `transcode` command before or after retyping.

#### Convert INT96 to Timestamp

INT96 is a deprecated timestamp format so lots of tools do not support it, you can use `--int96-to-timestamp` to convert all INT96 columns to INT64 columns with TIMESTAMP (NANOS) logical type.

If a timestamp falls outside the signed 64-bit nanosecond range (1677-09-21 through 2262-04-11 UTC), `retype` reports an error to prevent date wraparound.

Following example shows how to retype INT96 to TIMESTAMP so Apache parquet-cli can read the file:

```bash
$ parquet cat testdata/int96-nil-min-max.parquet
Argument error: INT96 is deprecated. As interim enable READ_INT96_AS_FIXED flag to read as byte array.
$ parquet-tools retype --int96-to-timestamp -s testdata/int96-nil-min-max.parquet /tmp/timestamp.parquet
$ parquet cat /tmp/timestamp.parquet
{"Utf8": "UTF8-1", "Int96": null}
{"Utf8": "UTF8-2", "Int96": null}
{"Utf8": "UTF8-3", "Int96": null}
...
```

#### Convert BSON to String

BSON is a binary format that some tools (e.g., DuckDB and hyparquet) do not support. You can use `--bson-to-string` to convert BSON columns to plain strings with STRING logical type. The BSON data is decoded and re-encoded as JSON strings.

JSON does not keep BSON's value types or field order, so different documents can become the same string: `{a: int32(1)}`, `{a: int64(1)}` and `{a: 1.0}` all become `{"a":1}`, an ObjectId becomes its hex text, and fields are written in sorted order. When a BSON column is a map key, two such keys in one map make `retype` stop with an error, as described in the note above.

The Parquet specification allows a map key of any type, but only string keys read consistently across tools; see [Non-string MAP Keys](compatibility.md#non-string-map-keys). Keep map keys as strings wherever possible, which `--bson-to-string` does for BSON keys.

```bash
$ parquet-tools retype --bson-to-string -s testdata/all-types.parquet /tmp/bson-to-string.parquet
```

Following example shows how to retype BSON to string so DuckDB can read the file:

```bash
$ duckdb -s 'select count(*) from "testdata/retype.parquet"'
IO Error:
Unsupported converted type (20)
$ parquet-tools retype --bson-to-string -s testdata/retype.parquet /tmp/retype.parquet
$ duckdb -s 'select count(*) from "/tmp/retype.parquet"'
┌──────────────┐
│ count_star() │
│    int64     │
├──────────────┤
│      3       │
└──────────────┘
```

#### Convert VARIANT to String

The `VARIANT` logical type is a semi-structured format that many tools may not yet support. You can use `--variant-to-string` to convert `VARIANT` columns to plain strings with `STRING` logical type. The data will be encoded as JSON strings.

```bash
$ parquet-tools retype --variant-to-string -s testdata/all-types.parquet /tmp/variant-to-string.parquet
```

#### Convert UUID to String

`UUID` logical type is stored as 16-byte `FIXED_LEN_BYTE_ARRAY`. You can use `--uuid-to-string` to convert `UUID` columns to plain strings with `STRING` logical type. The data will be encoded in the standard 8-4-4-4-12 format (e.g., `550e8400-e29b-41d4-a716-446655440000`).

```bash
$ parquet-tools retype --uuid-to-string -s testdata/all-types.parquet /tmp/uuid-to-string.parquet
```

#### Convert Repeated Primitive to LIST

Legacy Parquet files sometimes use "repeated primitive" columns instead of the standard 3-level LIST structure. Many modern tools (including Apache parquet-cli) expect the 3-level structure. You can use `--repeated-to-list` to convert these legacy columns to the standard format.

```bash
$ parquet-tools retype --repeated-to-list -s legacy.parquet output.parquet
```

#### Remove Geospatial Logical Type

Some tools may not support `GEOMETRY` or `GEOGRAPHY` logical types. You can use `--geo-to-binary` to remove these logical types from columns, keeping them as plain `BYTE_ARRAY` (WKB binary) without the geospatial annotation.

```bash
$ parquet-tools retype --geo-to-binary -s testdata/geospatial.parquet /tmp/geo-to-binary.parquet
```

#### Remove JSON Logical Type

Some tools may have issues with the JSON logical type annotation. You can use `--json-to-string` to remove the JSON logical type from columns, keeping them as plain BYTE_ARRAY (UTF8 string) without the JSON annotation.

```bash
$ parquet-tools retype --json-to-string -s input.parquet /tmp/json-to-string.parquet
```

#### Convert FLOAT16 to FLOAT32

FLOAT16 (half-precision floating point) is not supported by all tools. You can use `--float16-to-float32` to convert FLOAT16 columns to FLOAT32 (single-precision), which has wider compatibility.

```bash
$ parquet-tools retype --float16-to-float32 -s input.parquet /tmp/float16-to-float32.parquet
```

### row-count Command

`row-count` command provides total number of rows in the parquet file:

#### Show Number of Rows

```bash
$ parquet-tools row-count testdata/good.parquet
3
```

A file whose schema has no columns, such as one written from `pyarrow.table({})`, still counts the rows its footer declares, and `cat` prints one empty object per row:

```bash
$ parquet-tools row-count testdata/zero-column.parquet
3
$ parquet-tools cat testdata/zero-column.parquet
[{},{},{}]
```

### schema Command

Files whose schema elements do not form one complete root tree are rejected when opened, including trailing elements, missing declared children, and negative child counts.

`schema` command shows schema of the parquet file in different formats.

#### JSON Format

JSON format schema can be used directly in [parquet-go](https://github.com/parquet-tools/parquet-go) based Go programs:

```bash
$ parquet-tools schema testdata/good.parquet
{"Tag":"name=parquet_go_root, inname=Parquet_go_root","Fields":[{"Tag":"name=shoe_brand, inname=Shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=GZIP"},{"Tag":"name=shoe_name, inname=Shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=GZIP"}]}
```

Schema will output converted type and logical type when they are present in the parquet file, however, default settings will be ignored to make output shorter, e.g.,
* convertedtype=LIST
* convertedtype=MAP
* repetitiontype=REQUIRED
* type=STRUCT

**LIST and MAP:**

A group shows as `type=LIST` or `type=MAP` when either its converted type or its logical type says so, since writers may set only the logical type. A LIST may use any names for its repeated group and element, such as Athena's `bag` and `array_element`. A group annotated only by logical type is treated as LIST or MAP only in the standard layout, the same way `cat` reads it. A MAP whose repeated group and fields are not named `key_value`, `key`, and `value` shows as a struct, since that is how it is read; `transcode` and `merge` keep its values but write it without the MAP annotation. See [Non-standard LIST and MAP Layouts](compatibility.md#non-standard-list-and-map-layouts). Up to v1.56.3, such groups showed as plain structs, and `transcode` and `merge` failed on a MAP annotated only by logical type.

**VARIANT Logical Type:**

The `VARIANT` logical type is generated as `any` in the Go struct format, or `*any` when OPTIONAL, which tells an absent value from a `null` one and keeps a LIST element or MAP value OPTIONAL. Up to v1.58.4, an OPTIONAL `VARIANT` was generated as `any`, so a struct with such a LIST element or MAP value could not read the file it came from. You can also define your own struct to have more control over compression and encoding. See [Variant Data Type Support](#variant-data-type-support) for more details.

**Encoding Tag:**

The schema command now includes the `encoding` tag which shows the encoding used for each column (e.g., PLAIN, RLE, DELTA_BINARY_PACKED). This information is extracted from the first row group's metadata. Note that parquet files should use consistent encodings for the same column across different row groups - if a file has different encodings for the same column in different row groups, only the first encoding encountered will be shown in the schema.

> [!NOTE]
> If you need to verify encodings for each column across different row groups, use the [`inspect` command](#inspect-command) which provides detailed encoding information at the row group and page level.

The `compression` tag is always included in the schema output, showing the compression codec used for each column (e.g., SNAPPY, GZIP, ZSTD). The deprecated `--show-compression-codec` flag is accepted but has no effect.

Use `--skip-page-encoding` to skip reading page encoding information. This can significantly speed up the command for remote files (S3, GCS, HTTP) as it avoids reading page headers. When this flag is set, the `encoding` tag will not be included in the output. This option works with both JSON and Go struct formats.

```bash
$ parquet-tools schema --skip-page-encoding testdata/good.parquet
{"Tag":"name=parquet_go_root, inname=Parquet_go_root","Fields":[{"Tag":"name=shoe_brand, inname=Shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, compression=GZIP"},{"Tag":"name=shoe_name, inname=Shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, compression=GZIP"}]}

$ parquet-tools schema --format go --skip-page-encoding testdata/good.parquet
type Parquet_go_root struct {
	Shoe_brand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, compression=GZIP"`
	Shoe_name  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, compression=GZIP"`
}
```

Schema does not output `omitstats` tag as there is no reliable way to determine it.

#### Raw Format

Raw format is the schema directly dumped from parquet file, all other formats are derived from raw format. The `--skip-page-encoding` option also applies to raw format output.

```bash
$ parquet-tools schema --format raw testdata/good.parquet
{"repetition_type":"REQUIRED","name":"parquet_go_root","num_children":2,"children":[{"type":"BYTE_ARRAY","type_length":0,"repetition_type":"REQUIRED","name":"shoe_brand","converted_type":"UTF8","scale":0,"precision":0,"field_id":0,"logicalType":{"STRING":{}},"encoding":"PLAIN","compression":"GZIP"},{"type":"BYTE_ARRAY","type_length":0,"repetition_type":"REQUIRED","name":"shoe_name","converted_type":"UTF8","scale":0,"precision":0,"field_id":0,"logicalType":{"STRING":{}},"encoding":"PLAIN","compression":"GZIP"}]}
```

#### Go Struct Format

The Go format generates a struct definition with Parquet field tags. When migrating to `github.com/parquet-tools/parquet-go`, regenerate structs that used `string` for binary fields. The Go format now uses `[]byte` for INT96, FIXED_LEN_BYTE_ARRAY, and non-text BYTE_ARRAY fields. BYTE_ARRAY fields annotated as STRING (UTF8), JSON, or ENUM still use `string`.

The generated type represents one row even when the file marks the root as repeated. For a legacy LIST whose repeated group contains a repeated field, the Go struct preserves both levels and their column names.

A MAP with a struct key uses an anonymous Go struct. Binary fields in the key use `string` to preserve their bytes and keep them comparable. The renderer rejects OPTIONAL fields inside struct keys because Go compares pointer fields by address. It also rejects VARIANT keys and VARIANT fields inside struct keys, including OPTIONAL VARIANT fields, because their values can include maps and slices.

Sibling columns whose names map to the same Go name, such as `shoe_brand` and `Shoe_brand` from a case-sensitive writer, each get their own Go name. The column spelled exactly as that Go name keeps it, or else the first in schema order does, and the others take the first free numeric suffix from `_1`, as `Shoe_brand_1`. The JSON format uses the same names for `inname`, while every command still prints and writes the names stored in the file. Up to v1.58.4, every command panicked on such a file.

```bash
$ parquet-tools schema --format go testdata/good.parquet
type Parquet_go_root struct {
	Shoe_brand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=GZIP"`
	Shoe_name  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=GZIP"`
}
```

You can turn on `--camel-case` to convert field names from snake_case_name to CamelCaseName:

```bash
$ parquet-tools schema --format go --camel-case testdata/good.parquet
type Parquet_go_root struct {
	ShoeBrand string `parquet:"name=shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=GZIP"`
	ShoeName  string `parquet:"name=shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=GZIP"`
}
```

> [!IMPORTANT]
> parquet-go does not support composite type as map key or value in go struct tag as for now so `parquet-tools` will report error if there is such a field, you can still output in raw or JSON format:

```bash
$ parquet-tools schema -f go testdata/map-composite-value.parquet
parquet-tools: error: go struct does not support LIST as MAP value in Parquet_go_root.Scores

$ parquet-tools schema testdata/map-composite-value.parquet
{"Tag":"name=parquet_go_root, inname=Parquet_go_root","Fields":[{"Tag":"name=name, inname=Name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN"},{"Tag":"name=age, inname=Age, type=INT32, encoding=PLAIN"},{"Tag":"name=id, inname=Id, type=INT64, encoding=PLAIN"},{"Tag":"name=weight, inname=Weight, type=FLOAT, encoding=PLAIN"},{"Tag":"name=sex, inname=Sex, type=BOOLEAN, encoding=PLAIN"},{"Tag":"name=classes, inname=Classes, type=LIST","Fields":[{"Tag":"name=element, inname=Element, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN"}]},{"Tag":"name=scores, inname=Scores, type=MAP","Fields":[{"Tag":"name=key, inname=Key, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN"},{"Tag":"name=value, inname=Value, type=LIST","Fields":[{"Tag":"name=element, inname=Element, type=FLOAT, encoding=PLAIN"}]}]},{"Tag":"name=friends, inname=Friends, type=LIST","Fields":[{"Tag":"name=element, inname=Element","Fields":[{"Tag":"name=name, inname=Name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN"},{"Tag":"name=id, inname=Id, type=INT64, encoding=PLAIN"}]}]},{"Tag":"name=teachers, inname=Teachers, repetitiontype=REPEATED","Fields":[{"Tag":"name=name, inname=Name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN"},{"Tag":"name=id, inname=Id, type=INT64, encoding=PLAIN"}]}]}
```

#### CSV Format

CSV format is the schema that can be used to import from CSV files:

```bash
$ parquet-tools schema --format csv testdata/csv-good.parquet
name=Id, type=INT64, encoding=PLAIN
name=Name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN
name=Age, type=INT32, encoding=PLAIN
name=Temperature, type=FLOAT, encoding=PLAIN
name=Vaccinated, type=BOOLEAN, encoding=PLAIN
```

> [!NOTE]
> Since CSV is a flat 2D format, we cannot generate CSV schema for nested or optional columns:

```bash
$ parquet-tools schema -f csv testdata/csv-optional.parquet
parquet-tools: error: CSV does not support optional column
$ parquet-tools schema -f csv testdata/csv-nested.parquet
parquet-tools: error: CSV supports flat schema only
```

### shell-completions Command (Experimental)

`shell-completions` updates shell's rcfile with proper shell completions setting, this is an experimental feature at this moment, only bash is tested.

#### Install Shell Completions

To install shell completions, run:

```bash
$ parquet-tools shell-completions
```

You will not get output if everything runs well, you can check shell's rcfile, for example, `.bash_profile` or `.bashrc` for bash, to see what it added.

This command will return error if the same line is in shell's rcfile already.

#### Uninstall Shell Completions

To uninstall shell completions, run:

```bash
$ parquet-tools shell-completions --uninstall
```

You will not get output if everything runs well, you can check shell's rcfile, for example, `.bash_profile` or `.bashrc` for bash, to see what it removed.

This command will return error if the line does not exist in shell rcfile.

#### Use Shell Completions

Hit `<TAB>` key in command line when you need hint or want to auto complete current option.

### size Command

`size` command provides various size information, it can be raw data (compressed) size, uncompressed data size, or footer (meta data) size.

#### Show Raw Size

```bash
$ parquet-tools size testdata/good.parquet
480
```

#### Show Footer Size in JSON Format

```bash
$ parquet-tools size --query footer --json testdata/good.parquet
{"Footer":305}
```

#### Show All Sizes in JSON Format

```bash
$ parquet-tools size -q all -j testdata/good.parquet
{"Raw":480,"Uncompressed":330,"Footer":305}
```

### split Command

`split` command distributes data in source file into multiple parquet files. `--file-count` produces exactly the requested number of output files, while `--record-count` limits the number of rows in each output file.

Name of output files is determined by `--name-format` and will be used by `fmt.Sprintf`, default value is `result-%06d.parquet` which means output files will be under current directory with name `result-000000.parquet`, `result-000001.parquet`, etc., you can use any of file locations that support write operation, eg S3, or HDFS.

Other useful parameters include:
* `--fail-on-int96` to fail the command if source parquet file contains INT96 fields
* `--read-page-size` to tell how many rows will be read per batch from source

`split` preserves source schema writer directives such as column compression where possible. Use `transcode` when you need to change compression, compression levels, data page version, page size, or row group size.

#### Name format

Only one verb for integers is allowed, and it has to be variant of `%b`, `%d`, `%o`, `%x`, or `%X`.

```bash
$ parquet-tools split --name-format file-%0.2f.parquet --file-count 3 testdata/good.parquet
parquet-tools: error: invalid name format [file-%0.2f.parquet]: [%0.2f] is not an allowed format verb
$ parquet-tools split --name-format file.parquet --file-count 3 testdata/good.parquet
parquet-tools: error: invalid name format [file.parquet]: lack of usable verb
```

You can specify width and leading zeros:

```bash
$ parquet-tools split --name-format file-%04b.parquet --file-count 2 testdata/all-types.parquet
$ ls file-*
file-0000.parquet file-0001.parquet
```

#### Exact number of output files

When `--file-count` exceeds the source row count, the remaining outputs are valid schema-only Parquet files. This also means splitting an empty source with `--file-count N` creates `N` empty files.

```bash
$ parquet-tools row-count testdata/all-types.parquet
5
$ parquet-tools split --file-count 2 testdata/all-types.parquet
$ parquet-tools row-count result-000000.parquet
3
$ parquet-tools row-count result-000001.parquet
2
```

#### Maximum records in a file

```bash
$ parquet-tools row-count testdata/all-types.parquet
5
$ parquet-tools split --record-count 3 --name-format %d.parquet testdata/all-types.parquet
$ parquet-tools row-count 0.parquet
3
$ parquet-tools row-count 1.parquet
2
```

### transcode Command

`transcode` command converts a Parquet file to a new Parquet file with the same data but different encoding settings. This is useful for changing compression algorithms, optimizing file size, upgrading page formats, controlling statistics, or preparing files for systems with specific requirements.

The command reads data from a source Parquet file and writes it to a new output file with the specified encoding parameters. All data is preserved exactly - only the storage encoding changes. Writer encryption flags are described in [Writing Encrypted Parquet Files](#writing-encrypted-parquet-files). Reader encryption flags such as `--footer-key` and writer encryption flags such as `--writer-footer-key` can be combined to read encrypted input and write encrypted output with different keys.

> [!NOTE]
> `transcode` reads page-level encoding information from the source file to preserve encodings accurately. For remote files (S3, GCS, HTTP), this requires additional I/O to read page headers for each column. If you only need to inspect the schema structure, use `schema --skip-page-encoding` instead for faster results.

#### Change Compression Codec

Use the `--compression` / `-z` parameter to set the default compression algorithm for output fields that do not have `--field-compression`. This allows you to optimize file size, improve read/write performance, or ensure compatibility with systems that support specific compression codecs. See [Compression Codecs](#compression-codecs) for the complete list of available options. `--compression-level` sets file-level codec-specific compression levels; see [Compression Levels](#compression-levels).

Convert a Parquet file from SNAPPY to GZIP compression:

```bash
$ parquet-tools transcode -s testdata/good.parquet -z GZIP /tmp/good-gzip.parquet
$ parquet-tools row-count /tmp/good-gzip.parquet
3
```

Convert to ZSTD for better compression:

```bash
$ parquet-tools transcode -s testdata/all-types.parquet -z ZSTD /tmp/all-types-zstd.parquet
```

Create an uncompressed version for debugging:

```bash
$ parquet-tools transcode -s input.parquet -z UNCOMPRESSED output.parquet
```

#### Change Data Page Version

Use `--data-page-version` to change the data page format. See [Data Page Version](#data-page-version) for details.

```bash
$ parquet-tools transcode -s legacy.parquet --data-page-version=1 compatible.parquet
```

#### Field-Specific Encoding

Use the `--field-encoding` parameter to apply different encodings to specific fields.

The format is `--field-encoding field.path=ENCODING`, where `field.path` uses `--field-delimiter` (`.` by default). For nested structures, use the full path including intermediate elements like `list` for LIST types and `key_value` for MAP types.

Apply different encodings to different fields:

```bash
$ parquet-tools transcode -s input.parquet \
  --field-encoding name=DELTA_BYTE_ARRAY \
  --field-encoding age=DELTA_BINARY_PACKED \
  output.parquet
```

For nested fields, use the full path:

```bash
# For a LIST field named "classes" with string elements
$ parquet-tools transcode -s input.parquet \
  --field-encoding classes.list.element=DELTA_BYTE_ARRAY \
  output.parquet

# For nested struct fields
$ parquet-tools transcode -s input.parquet \
  --field-encoding teachers.name=DELTA_BYTE_ARRAY \
  --field-encoding friends.list.element.id=DELTA_BINARY_PACKED \
  output.parquet
```

**Path format for complex types:**
* **Simple fields**: `fieldname` (e.g., `name`, `age`)
* **Nested structs**: `parent.child` (e.g., `teachers.name`)
* **LIST elements**: `fieldname.list.element` (e.g., `classes.list.element`)
* **LIST of structs**: `fieldname.list.element.child` (e.g., `friends.list.element.id`)
* **MAP keys/values**: `fieldname.key_value.key` or `fieldname.key_value.value`

See [Encoding](#encoding) for supported encodings and compatible types.

> [!TIP]
> Use `parquet-tools schema` to see the field structure and determine the correct paths.

#### Control Statistics

Use the `--omit-stats` parameter to control whether column statistics are included in the output file. Statistics enable query engines to skip reading irrelevant data (predicate pushdown), but omitting them reduces file size and write overhead.

Omit statistics for smaller files:

```bash
$ parquet-tools transcode -s input.parquet --omit-stats true output.parquet
```

Ensure statistics are included:

```bash
$ parquet-tools transcode -s input.parquet --omit-stats false output.parquet
```

**Options:**
* `true` - Omit statistics from column chunks (smaller file size, less metadata, faster writes)
* `false` - Include statistics (enables predicate pushdown for query optimization)
* (empty) - Keep original statistics setting from source file

Statistics can also include `distinct_count`. A column chunk gets one when every data page is dictionary encoded, because the dictionary then holds one entry per distinct non-null value.

It is left out when that count would be wrong:

* The dictionary outgrew `--max-dictionary-size`, so the rest of the chunk fell back to `PLAIN` pages.
* `FLOAT`/`DOUBLE` holding a NaN, which never matches itself and so takes a fresh entry every time.
* `DECIMAL` backed by `BYTE_ARRAY`, where one value has several encodings. `FIXED_LEN_BYTE_ARRAY` decimals are fine.
* `FLOAT16`, where `-0.0` and `+0.0` are two entries but one value.
* `GEOMETRY`/`GEOGRAPHY`, where the byte-order flag in WKB gives one geometry two encodings.

`--omit-stats true` drops it along with the rest.

#### Field-Specific Compression

Use the `--field-compression` parameter to apply different compression codecs to specific fields. Field-specific compression takes precedence over the file-level default set by `--compression`.

The format is `--field-compression field.path=CODEC`, where `field.path` uses `--field-delimiter` (same format as `--field-encoding`).

Apply different compression codecs to different fields:

```bash
$ parquet-tools transcode -s testdata/good.parquet --field-compression shoe_brand=ZSTD --field-compression shoe_name=GZIP /tmp/field-compression.parquet
$ parquet-tools schema /tmp/field-compression.parquet
{"Tag":"name=parquet_go_root, inname=Parquet_go_root","Fields":[{"Tag":"name=shoe_brand, inname=Shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=ZSTD"},{"Tag":"name=shoe_name, inname=Shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=GZIP"}]}
```

For nested fields, use the full path. For example, to set compression for elements in a LIST field:

```bash
$ parquet-tools transcode -s testdata/map-composite-value.parquet --field-compression classes.list.element=ZSTD /tmp/field-compression-list.parquet
```

For nested struct fields (LIST of structs), specify the full path including intermediate elements:

```bash
$ parquet-tools transcode -s testdata/map-composite-value.parquet --field-compression friends.list.element.name=ZSTD --field-compression friends.list.element.id=BROTLI /tmp/field-compression-nested.parquet
```

When both file-level (`-z`/`--compression`) and field-level (`--field-compression`) compression are specified, field-level takes precedence for the specified fields, while file-level is used as the default for other fields:

```bash
$ parquet-tools transcode -s testdata/good.parquet --field-compression shoe_brand=ZSTD -z SNAPPY /tmp/mixed-compression.parquet
$ parquet-tools schema /tmp/mixed-compression.parquet
{"Tag":"name=parquet_go_root, inname=Parquet_go_root","Fields":[{"Tag":"name=shoe_brand, inname=Shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=ZSTD"},{"Tag":"name=shoe_name, inname=Shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=SNAPPY"}]}
```

**Supported compression codecs:**
* `UNCOMPRESSED` - No compression (fastest read/write, largest file size)
* `SNAPPY` - Fast compression with reasonable ratio (default)
* `GZIP` - Good compression ratio, slower than SNAPPY
* `LZ4` - Deprecated in Parquet format; use `LZ4_RAW` instead (Hadoop block framing)
* `LZ4_RAW` - LZ4 without frame format
* `ZSTD` - Excellent compression ratio with good speed
* `BROTLI` - High compression ratio, slower compression speed

See [Compression Codecs](#compression-codecs) for more details.

> [!TIP]
> Use `parquet-tools schema` to see the current compression codec for each field.

#### Field-Specific Bloom Filters

Use the `--field-bloom-filter` parameter to add, remove, or configure bloom filters on specific fields.

The format is `--field-bloom-filter field.path=VALUE`, where `field.path` uses `--field-delimiter` (same format as `--field-encoding`) and `VALUE` is one of:

* `true` - Enable bloom filter with default size (1024 bytes)
* `false` - Remove bloom filter from the field
* A power-of-2 number (minimum 32) - Enable bloom filter with the specified size in bytes

By default, existing bloom filters from the source file are preserved during transcode.

Add a bloom filter to a field:

```bash
$ parquet-tools transcode -s testdata/good.parquet --field-bloom-filter shoe_brand=true /tmp/bloom.parquet
```

Remove a bloom filter from a specific field (other fields' bloom filters are preserved):

```bash
$ parquet-tools transcode -s testdata/bloom-filter.parquet --field-bloom-filter ID=false /tmp/no-bloom-id.parquet
```

Add a bloom filter with a custom size (must be a power of 2, minimum 32 bytes):

```bash
$ parquet-tools transcode -s testdata/good.parquet --field-bloom-filter shoe_brand=2048 /tmp/bloom-custom.parquet
```

Configure bloom filters for multiple fields in a single command:

```bash
$ parquet-tools transcode -s input.parquet \
  --field-bloom-filter id=true \       # enable with default size
  --field-bloom-filter name=4096 \     # enable with 4096-byte filter
  --field-bloom-filter status=false \  # disable bloom filter
  output.parquet
```

#### Combine Multiple Options

You can combine multiple transcode options in a single command:

```bash
$ parquet-tools transcode -s testdata/good.parquet --data-page-version=2 --field-encoding shoe_brand=DELTA_BYTE_ARRAY --field-compression shoe_brand=ZSTD --omit-stats false -z SNAPPY /tmp/transcode-combined.parquet
$ parquet-tools schema /tmp/transcode-combined.parquet
{"Tag":"name=parquet_go_root, inname=Parquet_go_root","Fields":[{"Tag":"name=shoe_brand, inname=Shoe_brand, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=DELTA_BYTE_ARRAY, compression=ZSTD"},{"Tag":"name=shoe_name, inname=Shoe_name, type=BYTE_ARRAY, convertedtype=UTF8, logicaltype=STRING, encoding=PLAIN, compression=SNAPPY"}]}
```

This example upgrades the page format to v2, sets DELTA_BYTE_ARRAY encoding and ZSTD compression for the "shoe_brand" field, ensures statistics are included, and uses SNAPPY as the default compression for other fields.

#### INT96 Field Detection

Use the `--fail-on-int96` flag to detect and reject files containing INT96 fields.

INT96 is a [deprecated timestamp format](https://issues.apache.org/jira/browse/PARQUET-323) in Parquet. While `transcode` can process files with INT96 fields by default (without converting them), you can use this flag to detect them early in data pipelines.

Detect INT96 fields and fail:

```bash
$ parquet-tools transcode -s testdata/all-types.parquet --fail-on-int96 output.parquet
parquet-tools: error: field Int96 has type INT96 which is not supported
```

Process INT96 files normally (default behavior):

```bash
$ parquet-tools transcode -s testdata/all-types.parquet -z ZSTD output.parquet
# Succeeds - INT96 fields are preserved as-is
```

**Use cases:**
* Data validation pipelines - ensure no deprecated INT96 types exist
* Production systems - fail fast when encountering unsupported types
* Default behavior (flag not set) - INT96 fields are transcoded without modification

### version Command

`parquet-tools version` reports the same CLI version recorded in new Parquet files. Homebrew and release builds supply the version, build time, and source at link time. Plain Go builds leave build time and source empty. The Git commit timestamp can differ from the build time.

#### Print Version

```bash
$ parquet-tools version
v1.58.2
```

#### Print All Information

`-a` is equivalent to `-bs`.

```bash
$ parquet-tools version -a
v1.58.2
2026-11-20T21:55:12Z
Homebrew
```

#### Print Version and Build Time in JSON Format

```bash
$ parquet-tools version --build-time --json
{"Version":"v1.58.2","BuildTime":"2026-11-20T21:55:12Z"}
```

#### Print Version in JSON Format

```bash
$ parquet-tools version -j
{"Version":"v1.58.2"}
```

## Local Development

### Updating Benchmark History

Run `./scripts/gen-bench.sh <version>` to benchmark a tag or commit three times and update `benchmarks.md` with the median results. The script uses a temporary Git worktree, so the current branch and local changes are left in place.

### Generating GitHub Pages

`make pages-star` and `make pages-coverage` generate the project's GitHub Pages charts locally to `build/pages/`. Run both with `make pages`.

`make pages-coverage` collects coverage data and generates the chart. It checks out each day's latest commit, runs `go test`, and appends results to `build/coverage.csv` (sorted chronologically). Days with no commits carry forward the previous day's coverage, and days before the first commit with non-zero coverage are skipped. It also writes the per-package HTML coverage report to `build/pages/coverage.html` and the README coverage badge to `build/pages/coverage.svg`.

```bash
make pages-coverage                                                          # last 7 completed UTC days (default)
make pages-coverage COLLECT_ARGS="--start 2021-05-01"                       # full history from a date
make pages-coverage COLLECT_ARGS="--start 2024-01-01 --end 2024-06-01"      # explicit range
```

The coverage HTML chart and badge need no third-party modules. The companion PNG and `make pages-star` additionally require Python's `matplotlib`, which is **not** installed automatically; without it the coverage PNG is skipped with a warning and the rest of that run still succeeds. Install it with whichever tool fits your environment:

```bash
# apt (Debian/Ubuntu)
sudo apt install python3-matplotlib

# Homebrew (macOS)
brew install python3 && pip3 install matplotlib

# pip
pip install matplotlib

# uv / pyenv / virtualenv / etc.
uv pip install matplotlib
```

`make pages-star` also requires a `GITHUB_TOKEN` environment variable to fetch star data from the GitHub API.

The `github-pages` workflow runs the same targets weekly and publishes the result to <https://hangxie.github.io/parquet-tools/>. It seeds `build/coverage.csv` from the previously published copy so history accumulates across runs rather than living in the repository, and the coverage badge in this README is served from the same deployment.

## Credit

This project is inspired by:

* parquet-go/parquet-tools: https://github.com/xitongsys/parquet-go/tree/master/tool/parquet-tools/
* Python parquet-tools: https://pypi.org/project/parquet-tools/
* Java parquet-tools: https://mvnrepository.com/artifact/org.apache.parquet/parquet-tools
* Makefile: https://github.com/cisco-sso/kdk/blob/master/Makefile

Some test cases are from:

* https://registry.opendata.aws/binding-db/
* https://cloud.google.com/bigquery/docs/loading-data-cloud-storage-parquet
* https://azure.microsoft.com/en-us/services/open-datasets/catalog/
* https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
* https://pro.dp.la/developers/bulk-download
* https://exchange.aboutamazon.com/data-initiative
* https://github.com/apache/parquet-testing/

## License

This project is licensed under the [BSD 3-Clause License](LICENSE).

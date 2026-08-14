# Data Comparator Design

## Goal

Build a Spark utility that compares two datasets:

- Source A
- Source B

The same utility can be used for:

- Source to Bronze
- Bronze to Silver
- Silver to Gold

The utility should be driven by configuration. The Spark code should not be hardcoded for one table or one layer.

## Flow

```text
Source A connection + select statement
        |
        v
Source A DataFrame
        |
        v
Comparison Rules
        ^
        |
Source B DataFrame
        ^
        |
Source B connection + select statement
```

## Main Inputs

Each comparison needs:

```text
comparison_name
source_a connection
source_a select statement
source_b connection
source_b select statement
mapped key columns
columns to compare, including Source A to Source B column mapping
rules to run
```

## Example Config

```yaml
comparison_name: customer_source_to_bronze

source_a:
  name: source_customer
  connection_type: jdbc
  connection_name: sqlserver_source
  select_statement: |
    SELECT
      customer_id,
      first_name,
      last_name,
      email,
      status
    FROM dbo.customer

source_b:
  name: bronze_customer
  connection_type: spark_sql
  connection_name: databricks_bronze
  select_statement: |
    SELECT
      customer_id,
      first_name,
      last_name,
      email,
      status
    FROM bronze.customer

key_columns:
  - source_a: customer_id
    source_b: customer_id

compare_columns:
  - source_a: customer_id
    source_b: customer_id
  - source_a: first_name
    source_b: customer_first_name
  - source_a: last_name
    source_b: customer_last_name
  - source_a: email
    source_b: email_address
  - source_a: status
    source_b: customer_status

rules:
  row_count: true
  duplicate_keys: true
  missing_extra_records: true
  hash_match: true
```

## Architecture

```mermaid
flowchart LR
    Config["Config"]
    LoadA["Load Source A DataFrame"]
    LoadB["Load Source B DataFrame"]
    Rules["Run Comparison Rules"]
    Summary["Summary Result"]
    Details["Detail Result"]

    Config --> LoadA
    Config --> LoadB
    LoadA --> Rules
    LoadB --> Rules
    Rules --> Summary
    Rules --> Details
```

## Code Structure

Keep the first version small.

```text
data_comparator/
├── main.py
├── config_reader.py
├── dataframe_loader.py
├── rules.py
└── result_writer.py
```

### main.py

Controls the full process.

```text
1. Read config
2. Load Source A DataFrame
3. Load Source B DataFrame
4. Run comparison rules
5. Write results
```

### config_reader.py

Reads the YAML or JSON config.

### dataframe_loader.py

Creates a Spark DataFrame from a source definition.

Example responsibility:

```text
if connection_type = jdbc:
    use spark.read.jdbc

if connection_type = spark_sql:
    use spark.sql(select_statement)
```

### rules.py

Contains the comparison rules.

Start with only four rules:

```text
1. Row count
2. Duplicate mapped keys
3. Missing and extra records by mapped keys
4. Hash match
```

### result_writer.py

Writes summary and detail results.

## Runtime Steps

```mermaid
sequenceDiagram
    participant Main as main.py
    participant Config as Config Reader
    participant Loader as DataFrame Loader
    participant Rules as Rules
    participant Writer as Result Writer

    Main->>Config: read config
    Config-->>Main: comparison settings

    Main->>Loader: load Source A
    Loader-->>Main: df_a

    Main->>Loader: load Source B
    Loader-->>Main: df_b

    Main->>Rules: run rules
    Rules-->>Main: summary and detail results

    Main->>Writer: write results
```

## Rule 1: Row Count

Purpose:

```text
Check if Source A and Source B have the same number of rows.
```

Logic:

```text
count_a = df_a.count()
count_b = df_b.count()

if count_a == count_b:
    PASS
else:
    FAIL
```

Output:

```text
rule_name
status
source_a_count
source_b_count
difference
```

## Rule 2: Duplicate Keys

Purpose:

```text
Check if either dataset has duplicate business keys.
```

Logic:

```text
df_a group by Source A key columns, count > 1
df_b group by Source B key columns, count > 1
```

Output:

```text
DUPLICATE_IN_SOURCE_A
DUPLICATE_IN_SOURCE_B
```

## Rule 3: Missing and Extra Records

Purpose:

```text
Find mapped keys that exist in one dataset but not the other.
```

Logic:

```text
missing_in_b = df_a left anti join df_b on mapped keys
extra_in_b = df_b left anti join df_a on mapped keys
```

Diagram:

```mermaid
flowchart LR
    A["Source A keys"]
    B["Source B keys"]
    Missing["A keys not in B"]
    Extra["B keys not in A"]

    A --> Missing
    B --> Missing
    B --> Extra
    A --> Extra
```

Output:

```text
MISSING_IN_SOURCE_B
EXTRA_IN_SOURCE_B
```

## Rule 4: Hash Match

Purpose:

```text
Check if values match for records with the same key.
```

Logic:

```text
1. Select key columns and compare columns from Source A
2. Select mapped key columns and compare columns from Source B
3. Rename or alias columns to common comparison names
4. Normalize values
5. Create a row hash for Source A
6. Create a row hash for Source B
7. Join Source A and Source B by mapped keys
8. Compare hash values
```

Diagram:

```mermaid
flowchart LR
    A["Source A"]
    B["Source B"]
    HashA["Create hash A"]
    HashB["Create hash B"]
    Join["Join by mapped keys"]
    Compare["Compare hashes"]
    Result["Match / Mismatch"]

    A --> HashA
    B --> HashB
    HashA --> Join
    HashB --> Join
    Join --> Compare
    Compare --> Result
```

Normalize before hashing:

```text
trim strings
convert nulls to a standard value
format dates consistently
cast numbers consistently
use the same column order
```

Column names do not need to match between Source A and Source B.

Example mapping:

```text
Source A column     Source B column
customer_id         customer_id
first_name          customer_first_name
last_name           customer_last_name
email               email_address
status              customer_status
```

Before hashing, both sides should be converted into a common shape:

```text
comparison_customer_id
comparison_first_name
comparison_last_name
comparison_email
comparison_status
```

Output:

```text
MATCH
VALUE_MISMATCH
```

## Result Outputs

Keep only two outputs for the first version.

### Summary Result

One row per rule.

```text
run_id
comparison_name
rule_name
status
source_a_count
source_b_count
difference_count
message
run_timestamp
```

### Detail Result

One row per difference.

```text
run_id
comparison_name
rule_name
difference_type
key_value
source_a_hash
source_b_hash
run_timestamp
```

## First Version Scope

Build only this first:

```text
1. Read one comparison config
2. Load Source A using select statement
3. Load Source B using select statement
4. Run row count
5. Run duplicate key check using mapped keys
6. Run missing and extra record check using mapped keys
7. Run hash match
8. Write summary result
9. Write detail result
```

Do not build these in the first version:

```text
schema comparison
aggregate comparison
tolerance rules
column-level mismatch expansion
dashboard
historical reporting
```

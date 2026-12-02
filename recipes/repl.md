---
name: repl
category: repl-cli
provides: Interactive SQL prompt (REPL) built on the datafusion-cli crate
status: verified
verified: 2026-11-30
arrow_major: 60
crates: datafusion-cli@56.0.0
datafusion: 56.0.0
---

# REPL (interactive SQL prompt)

Give your tool the same interactive SQL prompt as
[datafusion-cli] — line
editing, history, multi-line statements, `\d`-style commands, formatted
result tables — running against a [`SessionContext`] that you build and
customize.

## Dependencies

`datafusion-cli` must be the **same version** as `datafusion`. For example 

```shell
cargo add datafusion@56.0.0
cargo add datafusion-cli@56.0.0
cargo add tokio@1 --features rt-multi-thread,macros
```

## Versions

`datafusion-cli` is released with DataFusion and shares its version number:
`datafusion-cli` `N.x.y` requires `datafusion` `N.x.y`. See the cross-crate
matrix in [base](base.md) for combining it with other recipes.

## Code

The library pieces used here:

| Item | Purpose |
|------|---------|
| [`exec_from_repl`] | The interactive prompt; returns when the user quits |
| [`exec_from_commands`] | Run SQL strings, print the results, and return |
| [`exec_from_files`] | Run SQL from files (`;`-terminated statements) |
| [`PrintOptions`] | Output format, row limit, timing lines, color |
| [`CliSessionContext`] | Trait for what the loop runs against; implemented for [`SessionContext`] |

This `src/main.rs` starts the prompt when run with no arguments, and
otherwise runs each argument as SQL and exits:

```rust
use std::process::ExitCode;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::*;
use datafusion_cli::exec;
use datafusion_cli::object_storage::instrumented::InstrumentedObjectStoreRegistry;
use datafusion_cli::print_format::PrintFormat;
use datafusion_cli::print_options::{MaxRows, PrintOptions};

#[tokio::main]
async fn main() -> ExitCode {
    // Print errors with Display (the SQL error message), not Debug
    if let Err(e) = run().await {
        eprintln!("Error: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run() -> Result<()> {
    // information_schema backs SHOW TABLES and the \d commands
    let config = SessionConfig::new().with_information_schema(true);
    // enable_url_table lets SQL read files by path: FROM 'trips.parquet'
    let ctx = SessionContext::new_with_config(config).enable_url_table();

    // Customize the session here, before any SQL runs: register tables,
    // functions, object stores, or the setup code of other recipes.
    ctx.sql("CREATE VIEW answer AS SELECT 42 AS x").await?;

    let mut print_options = PrintOptions {
        format: PrintFormat::Automatic,
        quiet: false,
        maxrows: MaxRows::Limited(40),
        color: true,
        instrumented_registry: Arc::new(InstrumentedObjectStoreRegistry::new()),
    };

    // SQL given as arguments: run each one, print the results, and exit.
    // No arguments: start the interactive prompt.
    let commands: Vec<String> = std::env::args().skip(1).collect();
    if commands.is_empty() {
        exec::exec_from_repl(&ctx, &mut print_options)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)))
    } else {
        exec::exec_from_commands(&ctx, commands, &print_options).await
    }
}
```

### Combining with other recipes

Apply the other recipe's session setup at the "Customize the session here"
comment. 

For example, to get a REPL that understands [Variant](variant.md), add that
recipe's dependencies and change two lines:

```rust
    let mut ctx = SessionContext::new_with_config(config).enable_url_table();
    datafusion_variant::register_all(&mut ctx)?;
```
To add flags or subcommands, parse them with the [cli](cli.md) recipe and
call [`exec_from_repl`] / [`exec_from_commands`] from the matching arm (for
example a `query` subcommand that runs its SQL argument, or starts the
prompt when none is given).

## Verify

Run from `workdir/<project_name>/`, using the
[`testing/data/trips.parquet`](../testing/data/README.md) fixture. First,
SQL as an argument:

```shell
cargo run -- "select count(*) from '../../testing/data/trips.parquet'"
```

Expected output (the elapsed time varies):

```text
+----------+
| count(*) |
+----------+
| 6        |
+----------+
1 row(s) fetched. 
Elapsed 0.026 seconds.
```

Then the prompt itself. It reads piped stdin the same way it reads a
terminal, so it can be checked without typing:

```shell
printf 'select x\nfrom answer;\n\\d answer\n' | cargo run
```

Expected output (the elapsed times vary):

```text
+----+
| x  |
+----+
| 42 |
+----+
1 row(s) fetched. 
Elapsed 0.014 seconds.

+---------------+--------------+------------+-------------+-----------+-------------+
| table_catalog | table_schema | table_name | column_name | data_type | is_nullable |
+---------------+--------------+------------+-------------+-----------+-------------+
| datafusion    | public       | answer     | x           | Int64     | NO          |
+---------------+--------------+------------+-------------+-----------+-------------+
1 row(s) fetched. 
Elapsed 0.001 seconds.

\q
```

Finally run `cargo run` with no arguments and check that a `> ` prompt
appears; `\?` lists the commands and `\q` (or Ctrl-D) exits.

## Notes

- **A statement runs when a line ends with `;`.** Until then the prompt
  keeps reading lines. Lines starting with `\` are commands: `\?` help,
  `\q` quit, `\d` list tables, `\d name` describe a table, `\i file` run a
  SQL file, `\pset format csv` change the output format.
- [`exec_from_repl`] prints SQL errors and keeps going. [`exec_from_commands`]
  and [`exec_from_files`] return the first error to the caller.
- `quiet: true` in [`PrintOptions`] drops the `N row(s) fetched` / `Elapsed`
  lines — useful when the output is consumed by another program.
  [`PrintFormat`] also has `Csv`, `Tsv`, `Json` and `NdJson`.
- `maxrows` only limits the `Table` / `Automatic` formats; use
  [`MaxRows::Unlimited`] to print everything.
- The prompt reads and writes its history in a file named `.history` in the
  current directory. The file name and the `> ` prompt text are not
  configurable in 56.0.0.
- Results are printed by `datafusion-cli`'s own formatter, not
  `DataFrame::show`, so extension types print as their storage: a Variant
  column shows as a `{metadata: ..., value: ...}` struct. Wrap it in
  `to_json(...)` to see JSON.
- Without [`with_information_schema(true)`], `\d` and `SHOW TABLES` fail.
- To change what happens to each statement (rewrite plans, add
  authorization, route to a remote engine), implement [`CliSessionContext`]
  for your own type and pass that instead of the [`SessionContext`]. See the
  [upstream example].
- The `datafusion-cli` binary's [`main.rs`] sets up more than this recipe: memory and disk limits, `NULL` display for
  nulls, `~/.datafusionrc`, a catalog that registers object stores on demand
  so `FROM 's3://bucket/file.parquet'` works
  ([`DynamicObjectStoreCatalog`]), and table functions
  such as `parquet_metadata` (the [`functions`] module). All of it is
  public API; copy the parts you need.
- The crate has no feature flags, so it always brings in the AWS, GCP and
  HTTP object store clients and `datafusion-spark`. Expect a longer first
  build than DataFusion alone.
- API docs: [docs.rs/datafusion-cli].

[datafusion-cli]: https://datafusion.apache.org/user-guide/cli/
[docs.rs/datafusion-cli]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/
[`exec_from_repl`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/exec/fn.exec_from_repl.html
[`exec_from_commands`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/exec/fn.exec_from_commands.html
[`exec_from_files`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/exec/fn.exec_from_files.html
[`PrintOptions`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/print_options/struct.PrintOptions.html
[`PrintFormat`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/print_format/enum.PrintFormat.html
[`MaxRows::Unlimited`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/print_options/enum.MaxRows.html
[`CliSessionContext`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/cli_context/trait.CliSessionContext.html
[`DynamicObjectStoreCatalog`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/catalog/struct.DynamicObjectStoreCatalog.html
[`functions`]: https://docs.rs/datafusion-cli/56.0.0/datafusion_cli/functions/index.html
[`SessionContext`]: https://docs.rs/datafusion/56.0.0/datafusion/execution/context/struct.SessionContext.html
[`with_information_schema(true)`]: https://docs.rs/datafusion/56.0.0/datafusion/prelude/struct.SessionConfig.html#method.with_information_schema
[upstream example]: https://github.com/apache/datafusion/blob/56.0.0/datafusion-cli/examples/cli-session-context.rs
[`main.rs`]: https://github.com/apache/datafusion/blob/56.0.0/datafusion-cli/src/main.rs

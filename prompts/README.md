# Prompts

Prompts describe complete example systems to build with the cookbook,
written as you would give them to a coding agent. 

<!-- Generated from prompt frontmatter by scripts/regen_index.py; do not edit by hand -->
<!-- BEGIN GENERATED: prompt-index -->
| Prompt | Builds | Uses Recipes |
|--------|--------|--------------|
| [flightsql-server](flightsql-server.md) | Flight SQL server exposing a directory of Parquet files, queried from the command line | base, cli, flight-sql-server, flight-sql-client |
| [variant-cli](variant-cli.md) | Command line tool for loading JSON into Variant Parquet files and quering them from an interactive SQL prompt | base, cli, repl, variant |
| [vortex-tpch](vortex-tpch.md) | TPC-H data generator writing Vortex files | base, cli, tpch, vortex |
<!-- END GENERATED: prompt-index -->

To add a prompt, copy [TEMPLATE.md](TEMPLATE.md), fill in the
frontmatter and every section, then regenerate the index tables with
`python3 scripts/regen_index.py`.

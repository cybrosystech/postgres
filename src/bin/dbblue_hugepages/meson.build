# Portions Copyright (c) 2026, dbblue / Cybrosys Technologies.

dbblue_hugepages_sources = files(
  'dbblue_hugepages.c',
)

dbblue_hugepages = executable('dbblue_hugepages',
  dbblue_hugepages_sources,
  dependencies: [frontend_code],
  kwargs: default_bin_args,
)
bin_targets += dbblue_hugepages

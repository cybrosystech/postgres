# Copyright (c) 2026, Cybrosys Technologies

tests += {
  'name': 'dbblue_wait_sampling',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'tap': {
    'env': {
      'enable_injection_points': get_option('injection_points') ? 'yes' : 'no',
    },
    'tests': [
      't/001_wait_sampling.pl',
      't/002_schema_squatting.pl',
      't/003_lwlock_release_on_error.pl',
      't/004_wait_event_registration_failure.pl',
      't/005_disable_reenable.pl',
      't/006_stale_queryid.pl',
      't/007_table_privileges.pl',
      't/008_retention.pl',
      't/009_history_intervals.pl',
      't/010_database_role_setting.pl',
      't/011_interval_reload.pl',
    ],
  },
}

package main

// loadAndOpen loads the config at path and opens its database, returning both:
// the shared first step of every DB-backed command. The caller closes the
// database.
func loadAndOpen(path string) (*Config, *database, error) {
	cfg, err := LoadConfig(path)
	if err != nil {
		return nil, nil, err
	}
	db, err := openDB(cfg)
	if err != nil {
		return nil, nil, err
	}
	return cfg, db, nil
}

// dbLabel renders a short, secret-free description of the configured database for
// logs and command output.
func dbLabel(cfg *Config) string {
	if cfg.DB.Postgres != "" {
		return "postgres"
	}
	if path, err := sqlitePath(cfg); err == nil {
		return "sqlite:" + path
	}
	return "sqlite"
}

package config

import (
	"context"

	dbm "github.com/cometbft/cometbft-db"

	"github.com/cometbft/cometbft/libs/log"
	"github.com/cometbft/cometbft/libs/service"
)

// ServiceProvider takes a config and a logger and returns a ready to go Node.
type ServiceProvider func(context.Context, *Config, log.Logger) (service.Service, error)

// DBContext specifies config information for loading a new DB.
type DBContext struct {
	ID     string
	Config *Config
}

// DBProvider takes a DBContext and returns an instantiated DB.
type DBProvider func(*DBContext) (dbm.DB, error)

// DefaultDBProvider returns a database using the DBBackend and DBDir
// specified in the Config.
func DefaultDBProvider(ctx *DBContext) (dbm.DB, error) {
	dbType := dbm.BackendType(ctx.Config.DBBackend)
	opts := ctx.Config.DBOpts
	var err error
	var db dbm.DB
	if opts != "" {
		db, err = dbm.NewDBWithOpts(ctx.ID, dbType, ctx.Config.DBDir(), opts)
		if err != nil {
			return db, err
		}
	} else {
		db, err = dbm.NewDB(ctx.ID, dbType, ctx.Config.DBDir())
		if err != nil {
			return db, err
		}
	}
	if ctx.Config.BanCacheDB {
		return db, nil
	}
	return dbm.NewCacheDB(db, 10000)
}

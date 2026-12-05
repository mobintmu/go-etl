package config

import (
	"errors"
	"os"

	"github.com/joho/godotenv"
	"github.com/ory/viper"
)

type Config struct {
	Name              string
	HTTPPort          int
	HTTPAddress       string
	LogLevel          string
	PostgresWrite     DBConfig
	PostgresReadTest  DBConfig
	PostgresWriteTest DBConfig
	ClickHouseTest    DBConfig
	ENV               string
}

type DBConfig struct {
	Driver       string
	Host         string
	Port         int
	DBName       string
	User         string
	Password     string
	MaxOpenConns int
	MaxIdleConns int
}

func NewConfig() (*Config, error) {
	if os.Getenv("ENV") == "test" {
		if _, err := os.Stat(".env.test"); !errors.Is(err, os.ErrNotExist) {
			return LoadFile(".env.test")
		}
	}
	return LoadFile(".env")
}

// LoadFile reads local defaults. Environment variables take precedence.
func LoadFile(path string) (*Config, error) {
	values, err := godotenv.Read(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	v := viper.New()
	v.AutomaticEnv()
	v.AllowEmptyEnv(true)
	for key, value := range values {
		v.SetDefault(key, value)
	}
	return &Config{
		Name:              v.GetString("APP_NAME"),
		HTTPPort:          v.GetInt("HTTP_PORT"),
		HTTPAddress:       v.GetString("HTTP_ADDRESS"),
		LogLevel:          v.GetString("LOG_LEVEL"),
		ENV:               v.GetString("ENV"),
		PostgresWrite:     database(v, "DEST_DRIVER", "PG_"),
		PostgresReadTest:  database(v, "READ_TEST_DRIVER", "READ_TEST_PG_"),
		PostgresWriteTest: database(v, "WRITE_TEST_DRIVER", "WRITE_TEST_PG_"),
		ClickHouseTest:    database(v, "CH_TEST_DRIVER", "CH_TEST_"),
	}, nil
}

func database(v *viper.Viper, driverKey, prefix string) DBConfig {
	return DBConfig{
		Driver:       v.GetString(driverKey),
		Host:         v.GetString(prefix + "HOST"),
		Port:         v.GetInt(prefix + "PORT"),
		DBName:       v.GetString(prefix + "DB"),
		User:         v.GetString(prefix + "USER"),
		Password:     v.GetString(prefix + "PASSWORD"),
		MaxOpenConns: v.GetInt(prefix + "MAX_OPEN_CONNS"),
		MaxIdleConns: v.GetInt(prefix + "MAX_IDLE_CONNS"),
	}
}

func (c *Config) IsTest() bool {
	return c.ENV == "test"
}

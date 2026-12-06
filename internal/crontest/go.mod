module github.com/luminyra/tick/internal/crontest

go 1.27

require (
	github.com/luminyra/tick v0.0.0
	github.com/robfig/cron/v3 v3.0.1
)

require (
	github.com/luminyra/conc v0.1.0 // indirect
	github.com/luminyra/errs v0.1.0 // indirect
	github.com/luminyra/obs v0.1.0 // indirect
	github.com/luminyra/resil v0.2.0 // indirect
)

replace github.com/luminyra/tick => ../..

module github.com/luminyra/tick/examples/withsrv

go 1.27

require (
	github.com/luminyra/srv v0.10.0
	github.com/luminyra/tick v0.3.0
)

require (
	github.com/luminyra/conc v0.5.0 // indirect
	github.com/luminyra/errs v0.2.0 // indirect
	github.com/luminyra/fp v0.3.0 // indirect
	github.com/luminyra/resil v0.6.1 // indirect
)

replace github.com/luminyra/tick => ../..

proto:
	protoc --go_out=. --go-grpc_out=. example.proto

clean:	
	rm -rf example
	rm -rf go.mod
	rm -rf go.sum
	go clean -modcache

runn1:
	go run basededatos/nodo1.go
runn2:
	go run basededatos/nodo2.go
runn3:
	go run basededatos/nodo3.go
runr:
	go run productores/Riploy.go
runf:
	go run productores/Falabellox.go
runp:
	go run productores/Parisio.go
runb:
	go run broker/broker.go

	
init:
	export PATH="$PATH:$(go env GOPATH)/bin"
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	echo $$PATH
	go mod init example		
	
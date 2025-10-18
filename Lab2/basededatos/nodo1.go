package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	proto "Lab2/Lab2/proto" // Importa el paquete generado por gRPC

	"google.golang.org/grpc"
)

// NodoDB representa un nodo de base de datos
type NodoDB struct {
	proto.UnimplementedBrokerServiceServer
	mu     sync.Mutex
	offers map[string]proto.Offer // Mapa para almacenar las ofertas
	nodeID string                 // Identificador del nodo
}

func (n *NodoDB) SendOffer(ctx context.Context, offer *proto.Offer) (*proto.Response, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Almacenar la oferta en el nodo (override con la versión más reciente)
	n.offers[offer.OfferId] = *offer

	// Simular almacenamiento persistente con marca de tiempo local
	_ = time.Now()

	// Responder al broker con un ACK
	response := &proto.Response{
		Message: fmt.Sprintf("ACK: Oferta %s almacenada en %s", offer.OfferId, n.nodeID),
	}
	return response, nil
}

func (n *NodoDB) GetHistory(ctx context.Context, req *proto.HistoryRequest) (*proto.HistoryResponse, error) {
	n.mu.Lock()
	defer n.mu.Unlock()

	// Devolver todas las ofertas almacenadas en este nodo
	var offers []*proto.Offer
	for _, offer := range n.offers {
		o := offer
		offers = append(offers, &o)
	}

	response := &proto.HistoryResponse{
		Offers: offers,
	}
	return response, nil
}

func main() {
	// Crear un servidor gRPC
	server := grpc.NewServer()

	// Inicializar el nodo con un ID único
	nodo := &NodoDB{
		nodeID: "DB1", // Cambiar a DB2 o DB3 en los otros archivos
		offers: make(map[string]proto.Offer),
	}

	// Registrar el servidor del nodo
	proto.RegisterBrokerServiceServer(server, nodo)

	// Intentar resincornizar con pares en segundo plano (eventual consistency)
	go func() {
		time.Sleep(500 * time.Millisecond) // breve espera antes de intentar sync
		peers := []string{"localhost:50053", "localhost:50054"}
		for _, p := range peers {
			conn, err := grpc.Dial(p, grpc.WithInsecure(), grpc.WithBlock(), grpc.WithTimeout(1*time.Second))
			if err != nil {
				continue
			}
			client := proto.NewBrokerServiceClient(conn)
			// Intentar obtener historial y guardar ofertas localmente
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			resp, err := client.GetHistory(ctx, &proto.HistoryRequest{ConsumerId: "sync"})
			cancel()
			_ = conn.Close()
			if err != nil || resp == nil {
				continue
			}
			nodo.mu.Lock()
			for _, of := range resp.Offers {
				nodo.offers[of.OfferId] = *of
			}
			nodo.mu.Unlock()
		}
	}()

	// Configurar el puerto de escucha (puedes cambiar el puerto si es necesario)
	listener, err := net.Listen("tcp", ":50052") // Puerto distinto para cada nodo (50052, 50053, 50054)
	if err != nil {
		log.Fatalf("Error al escuchar en el puerto: %v", err)
	}

	// Iniciar el servidor
	fmt.Printf("Nodo %s escuchando en el puerto 50052...\n", nodo.nodeID)
	if err := server.Serve(listener); err != nil {
		log.Fatalf("Error al iniciar el servidor: %v", err)
	}
}

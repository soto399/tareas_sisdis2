package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	proto "Lab2/Lab2/proto" // Import correcto según go.mod y option go_package

	"google.golang.org/grpc"
)

type BrokerServer struct {
	proto.UnimplementedBrokerServiceServer
	// Aquí podrías incluir cualquier estructura adicional que necesites, como una base de datos en memoria
	offers []*proto.Offer // Guarda las ofertas recibidas
	// Registro de productores autorizados
	producers map[string]bool
	// Idempotencia: para cada producer, set de offer IDs ya procesadas
	processed map[string]map[string]bool
}

const (
	N = 3 // número total de réplicas
	W = 2 // quorum de escritura
	R = 2 // quorum de lectura
)

// sendToNodesQuorum intenta enviar la oferta a los N nodos y espera al menos W ACKs.
func (s *BrokerServer) sendToNodesQuorum(ctx context.Context, offer *proto.Offer) (int, error) {
	nodes := []string{"localhost:50052", "localhost:50053", "localhost:50054"}
	var mu sync.Mutex
	var wg sync.WaitGroup
	ackCount := 0

	// timeout por cada llamada
	timeout := 2 * time.Second

	for _, node := range nodes {
		wg.Add(1)
		go func(nodeAddr string) {
			defer wg.Done()
			cctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()

			conn, err := grpc.DialContext(cctx, nodeAddr, grpc.WithInsecure(), grpc.WithBlock())
			if err != nil {
				log.Printf("No se pudo conectar con el nodo %s: %v", nodeAddr, err)
				return
			}
			defer conn.Close()

			client := proto.NewBrokerServiceClient(conn)
			_, err = client.SendOffer(cctx, offer)
			if err != nil {
				log.Printf("Error al enviar la oferta al nodo %s: %v", nodeAddr, err)
				return
			}

			mu.Lock()
			ackCount++
			mu.Unlock()
		}(node)
	}

	// Esperar a que terminen las llamadas (pero no más de un timeout razonable)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(timeout + 500*time.Millisecond):
		// continue, contaremos los ACKs recibidos hasta ahora
	}

	if ackCount < W {
		return ackCount, fmt.Errorf("no se alcanzó quorum de escritura: %d/%d", ackCount, W)
	}
	return ackCount, nil
}

func (s *BrokerServer) SendOffer(ctx context.Context, offer *proto.Offer) (*proto.Response, error) {
	// Validación
	if offer.OfferId == "" {
		return nil, fmt.Errorf("offer_id is required")
	}

	// Verificar que el producer esté registrado
	if s.producers == nil || !s.producers[offer.ProducerId] {
		return nil, fmt.Errorf("producer %s not registered", offer.ProducerId)
	}

	// Idempotencia: descartar duplicados
	if s.processed == nil {
		s.processed = make(map[string]map[string]bool)
	}
	if _, ok := s.processed[offer.ProducerId]; !ok {
		s.processed[offer.ProducerId] = make(map[string]bool)
	}
	if s.processed[offer.ProducerId][offer.OfferId] {
		return &proto.Response{Message: fmt.Sprintf("duplicate offer %s ignored", offer.OfferId)}, nil
	}

	// Intentar enviar a los nodos y esperar quorum W
	ackCount, err := s.sendToNodesQuorum(ctx, offer)
	if err != nil {
		// No alcanzó quorum: responder error al productor
		return nil, fmt.Errorf("no se pudo almacenar la oferta en quorum: %v", err)
	}

	// Guardar en el broker local también (opcional pero útil para consultas)
	s.offers = append(s.offers, offer)

	// Marcar como procesada (idempotencia)
	s.processed[offer.ProducerId][offer.OfferId] = true

	response := &proto.Response{
		Message: fmt.Sprintf("Oferta %s recibida y replicada (%d acks)", offer.OfferId, ackCount),
	}
	return response, nil
}

func (s *BrokerServer) GetHistory(ctx context.Context, req *proto.HistoryRequest) (*proto.HistoryResponse, error) {
	// Implementación de lectura por quorum R: consultar los N nodos y devolver
	// solo las ofertas que aparecen en al menos R respuestas.
	nodes := []string{"localhost:50052", "localhost:50053", "localhost:50054"}
	type result struct {
		offers []*proto.Offer
		err    error
	}

	ch := make(chan result, len(nodes))
	timeout := 2 * time.Second

	// Consultar cada nodo en paralelo
	for _, node := range nodes {
		go func(nodeAddr string) {
			cctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			conn, err := grpc.DialContext(cctx, nodeAddr, grpc.WithInsecure(), grpc.WithBlock())
			if err != nil {
				ch <- result{nil, err}
				return
			}
			defer conn.Close()
			client := proto.NewBrokerServiceClient(conn)
			resp, err := client.GetHistory(cctx, req)
			if err != nil {
				ch <- result{nil, err}
				return
			}
			ch <- result{resp.Offers, nil}
		}(node)
	}

	// Recolectar respuestas con un deadline
	collected := 0
	offerCounts := make(map[string]int)
	offerSamples := make(map[string]*proto.Offer)

	deadline := time.After(timeout + 500*time.Millisecond)
	for collected < len(nodes) {
		select {
		case r := <-ch:
			collected++
			if r.err != nil || r.offers == nil {
				continue
			}
			for _, of := range r.offers {
				id := of.OfferId
				offerCounts[id]++
				// Guardar una muestra para devolver más tarde
				if _, ok := offerSamples[id]; !ok {
					// Hacer una copia ligera
					tmp := *of
					offerSamples[id] = &tmp
				}
			}
		case <-deadline:
			// tiempo agotado, procesar lo que tengamos
			collected = len(nodes)
		}
	}

	// Seleccionar ofertas que alcanzaron quorum R
	var resultOffers []*proto.Offer
	for id, cnt := range offerCounts {
		if cnt >= R {
			if sample, ok := offerSamples[id]; ok {
				resultOffers = append(resultOffers, sample)
			}
		}
	}

	// También podríamos complementar con las ofertas locales del broker si lo deseamos,
	// pero aquí seguimos la regla: lectura válida sólo si al menos R nodos coinciden.

	return &proto.HistoryResponse{Offers: resultOffers}, nil
}

// Registro de productores
func (s *BrokerServer) RegisterProducer(ctx context.Context, req *proto.RegisterRequest) (*proto.RegisterResponse, error) {
	if req == nil || req.ProducerId == "" {
		return &proto.RegisterResponse{Ok: false, Message: "producer_id required"}, nil
	}
	if s.producers == nil {
		s.producers = make(map[string]bool)
	}
	s.producers[req.ProducerId] = true
	return &proto.RegisterResponse{Ok: true, Message: "registered"}, nil
}

// Función para enviar una oferta a todos los nodos
func (s *BrokerServer) SendOfferToNodes(ctx context.Context, offer *proto.Offer) (*proto.Response, error) {
	// Conectar con cada uno de los nodos
	nodes := []string{"localhost:50052", "localhost:50053", "localhost:50054"} // Puertos de los nodos
	var lastErr error
	for _, node := range nodes {
		conn, err := grpc.DialContext(ctx, node, grpc.WithInsecure(), grpc.WithBlock())
		if err != nil {
			log.Printf("No se pudo conectar con el nodo %s: %v", node, err)
			lastErr = err
			continue
		}

		client := proto.NewBrokerServiceClient(conn)
		_, err = client.SendOffer(ctx, offer)
		// Close the connection immediately after use
		_ = conn.Close()
		if err != nil {
			log.Printf("Error al enviar la oferta al nodo %s: %v", node, err)
			lastErr = err
		}
	}

	if lastErr != nil {
		return &proto.Response{
			Message: fmt.Sprintf("Oferta %s enviada con errores", offer.OfferId),
		}, nil
	}

	return &proto.Response{
		Message: fmt.Sprintf("Oferta %s enviada a todos los nodos", offer.OfferId),
	}, nil
}

func main() {
	// Crear el servidor gRPC
	server := grpc.NewServer()

	// Registrar el servidor del broker con gRPC
	brokerServer := &BrokerServer{}
	proto.RegisterBrokerServiceServer(server, brokerServer)

	// Escuchar en el puerto (puedes elegir otro puerto si lo deseas)
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("Error al escuchar en el puerto: %v", err)
	}

	// Iniciar el servidor
	fmt.Println("El Broker está escuchando en el puerto 50051...")
	if err := server.Serve(listener); err != nil {
		log.Fatalf("Error al iniciar el servidor: %v", err)
	}

}

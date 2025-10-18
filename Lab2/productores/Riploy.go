package main

import (
	"context"
	"encoding/csv"
	"fmt"
	"log"
	"math/rand"
	"os"
	"strconv"
	"time"

	proto "Lab2/Lab2/proto" // Asegúrate de que esta ruta coincida con la ubicación de tu paquete generado

	"google.golang.org/grpc"
)

func main() {
	// Configura la conexión al broker
	conn, err := grpc.Dial("localhost:50051", grpc.WithInsecure(), grpc.WithBlock())
	if err != nil {
		log.Fatalf("Error al conectar con el broker: %v", err)
	}
	defer conn.Close()

	// Crea un cliente gRPC para interactuar con el broker
	client := proto.NewBrokerServiceClient(conn)

	// Registrar el productor
	producerID := "Riploy-01"
	regResp, err := client.RegisterProducer(context.Background(), &proto.RegisterRequest{ProducerId: producerID, Store: "Riploy"})
	if err != nil || regResp == nil || !regResp.Ok {
		log.Fatalf("Registro de productor falló: %v, resp: %v", err, regResp)
	}

	// Leer catálogo CSV
	f, err := os.Open("catálogos/riploy_catalogo.csv")
	if err != nil {
		log.Fatalf("No se pudo abrir catálogo: %v", err)
	}
	defer f.Close()
	r := csv.NewReader(f)
	records, err := r.ReadAll()
	if err != nil {
		log.Fatalf("Error leyendo CSV: %v", err)
	}

	type Item struct {
		Category string
		Product  string
		Price    float64
		Stock    int32
	}
	var items []Item
	for i, row := range records {
		if i == 0 {
			continue
		} // encabezado
		if len(row) < 6 {
			continue
		}
		precio, _ := strconv.ParseFloat(row[4], 64)
		stk64, _ := strconv.ParseInt(row[5], 10, 32)
		items = append(items, Item{Category: row[2], Product: row[3], Price: precio, Stock: int32(stk64)})
	}
	if len(items) == 0 {
		log.Fatalf("Catálogo vacío para Riploy")
	}

	rand.Seed(time.Now().UnixNano())
	for {
		time.Sleep(time.Duration(1000+rand.Intn(1000)) * time.Millisecond)
		it := items[rand.Intn(len(items))]
		discount := 0.10 + rand.Float64()*(0.50-0.10)
		price := it.Price * (1.0 - discount)
		// stock random entre 1 y item.Stock
		stock := it.Stock - int32(rand.Intn(3))
		if stock <= 0 {
			stock = 1
		}

		offer := &proto.Offer{
			OfferId:    fmt.Sprintf("%d", time.Now().UnixNano()),
			ProducerId: producerID,
			Store:      "Riploy",
			Category:   it.Category,
			Product:    it.Product,
			Price:      price,
			Stock:      stock,
			Date:       time.Now().Format("2006-01-02 15:04:05"),
		}

		// Añadir producer id sólo si existe en el generated proto (se regenerará)
		// Esto quedará en el campo correspondiente después de regenerar los pb.go
		// Envío
		resp, err := client.SendOffer(context.Background(), offer)
		if err != nil {
			log.Printf("Error al enviar oferta: %v", err)
			continue
		}
		fmt.Printf("Oferta enviada: %s -> broker: %s\n", offer.OfferId, resp.Message)
	}

}

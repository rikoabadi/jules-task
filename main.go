package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/libp2p/go-libp2p"
	dht "github.com/libp2p/go-libp2p-kad-dht"
	pubsub "github.com/libp2p/go-libp2p-pubsub"
	"github.com/libp2p/go-libp2p/core/host"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/libp2p/go-libp2p/p2p/discovery/routing"
	"github.com/libp2p/go-libp2p/p2p/discovery/util"
)

const (
	DiscoveryNamespace = "p2p-universal-v1"
	PubSubTopicName    = "p2p-universal-v1"
	ListenAddr         = "127.0.0.1:8080"
)

type Engine struct {
	Host       host.Host
	DHT        *dht.IpfsDHT
	PubSub     *pubsub.PubSub
	Topic      *pubsub.Topic
	Peers      sync.Map // peer.ID (string) -> time.Time
	ctx        context.Context
	cancel     context.CancelFunc
	httpServer *http.Server
}

func (e *Engine) ServeAPI() {
	mux := http.NewServeMux()

	// Endpoint 1: GET /status
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		status := map[string]interface{}{
			"node_id":     e.Host.ID().String(),
			"connections": len(e.Host.Network().Peers()),
			"status":      "online",
			"namespaces":  []string{DiscoveryNamespace},
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(status)
	})

	// Endpoint 2: GET /peers
	mux.HandleFunc("/peers", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		peerList := []string{}
		e.Peers.Range(func(key, value interface{}) bool {
			peerList = append(peerList, key.(string))
			return true
		})
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(peerList)
	})

	// Endpoint 3: POST /broadcast
	mux.HandleFunc("/broadcast", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var payload interface{}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}
		data, err := json.Marshal(payload)
		if err != nil {
			http.Error(w, "JSON marshal failed", http.StatusInternalServerError)
			return
		}
		if err := e.Topic.Publish(e.ctx, data); err != nil {
			http.Error(w, "Publish failed", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "success"})
	})

	// Endpoint 4: POST /shutdown
	mux.HandleFunc("/shutdown", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "shutting down"})
		go func() {
			time.Sleep(1 * time.Second)
			e.Shutdown()
		}()
	})

	e.httpServer = &http.Server{
		Addr:    ListenAddr,
		Handler: mux,
	}

	log.Printf("Starting Local API at http://%s", ListenAddr)
	if err := e.httpServer.ListenAndServe(); err != http.ErrServerClosed {
		log.Printf("HTTP server error: %v", err)
	}
}

func (e *Engine) Shutdown() {
	log.Println("Shutting down Engine...")
	e.cancel()
	if e.Topic != nil {
		e.Topic.Close()
	}
	if e.DHT != nil {
		e.DHT.Close()
	}
	if e.Host != nil {
		e.Host.Close()
	}
	if e.httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		e.httpServer.Shutdown(ctx)
	}
	os.Exit(0)
}

func NewEngine(ctx context.Context) (*Engine, error) {
	ctx, cancel := context.WithCancel(ctx)

	// 1. Initialize Host
	h, err := libp2p.New(
		libp2p.ListenAddrStrings("/ip4/0.0.0.0/tcp/0"),
		// Future proofing for Tor:
		// libp2p.Transport(tor.New),
	)
	if err != nil {
		cancel()
		return nil, err
	}

	// 2. Initialize DHT
	kadDht, err := dht.New(ctx, h)
	if err != nil {
		cancel()
		return nil, err
	}
	if err = kadDht.Bootstrap(ctx); err != nil {
		cancel()
		return nil, err
	}

	// 3. Initialize PubSub (GossipSub)
	ps, err := pubsub.NewGossipSub(ctx, h)
	if err != nil {
		cancel()
		return nil, err
	}

	topic, err := ps.Join(PubSubTopicName)
	if err != nil {
		cancel()
		return nil, err
	}

	sub, err := topic.Subscribe()
	if err != nil {
		cancel()
		return nil, err
	}

	engine := &Engine{
		Host:   h,
		DHT:    kadDht,
		PubSub: ps,
		Topic:  topic,
		ctx:    ctx,
		cancel: cancel,
	}

	// Message handler for GossipSub
	go func() {
		for {
			msg, err := sub.Next(ctx)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("Subscription error: %v", err)
				continue
			}
			if msg.ReceivedFrom == h.ID() {
				continue
			}
			log.Printf("P2P Message from %s: %s", msg.ReceivedFrom, string(msg.Data))
		}
	}()

	// Connect to bootstrap nodes
	for _, paddr := range dht.DefaultBootstrapPeers {
		addrinfo, _ := peer.AddrInfoFromP2pAddr(paddr)
		go h.Connect(ctx, *addrinfo)
	}

	// Discovery and Peer Management
	routingDiscovery := routing.NewRoutingDiscovery(kadDht)
	util.Advertise(ctx, routingDiscovery, DiscoveryNamespace)

	go func() {
		for {
			peerChan, err := routingDiscovery.FindPeers(ctx, DiscoveryNamespace)
			if err != nil {
				time.Sleep(10 * time.Second)
				continue
			}

			for p := range peerChan {
				if p.ID == h.ID() || len(p.Addrs) == 0 {
					continue
				}
				if err := h.Connect(ctx, p); err == nil {
					engine.Peers.Store(p.ID.String(), time.Now())
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(20 * time.Second):
			}
		}
	}()

	// Periodic cleanup of peer list
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(15 * time.Second):
				connected := h.Network().Peers()
				engine.Peers.Range(func(key, value interface{}) bool {
					idStr := key.(string)
					found := false
					for _, cp := range connected {
						if cp.String() == idStr {
							found = true
							break
						}
					}
					if !found {
						engine.Peers.Delete(idStr)
					}
					return true
				})
			}
		}
	}()

	return engine, nil
}

func main() {
	ctx := context.Background()
	engine, err := NewEngine(ctx)
	if err != nil {
		log.Fatalf("Failed to create engine: %v", err)
	}

	fmt.Printf("P2P Engine Started. Node ID: %s\n", engine.Host.ID().String())

	// Handle signals for clean shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigChan
		engine.Shutdown()
	}()

	// Start API server (blocking)
	engine.ServeAPI()
}

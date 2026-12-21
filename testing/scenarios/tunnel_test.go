package scenarios

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	stdnet "net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/anypb"

	core "github.com/v2fly/v2ray-core/v5"
	"github.com/v2fly/v2ray-core/v5/app/proxyman"
	"github.com/v2fly/v2ray-core/v5/app/router"
	"github.com/v2fly/v2ray-core/v5/app/tunnel"
	"github.com/v2fly/v2ray-core/v5/common/net"
	"github.com/v2fly/v2ray-core/v5/common/protocol"
	"github.com/v2fly/v2ray-core/v5/common/serial"
	"github.com/v2fly/v2ray-core/v5/common/uuid"
	"github.com/v2fly/v2ray-core/v5/proxy/blackhole"
	"github.com/v2fly/v2ray-core/v5/proxy/vmess"
	"github.com/v2fly/v2ray-core/v5/proxy/vmess/inbound"
	"github.com/v2fly/v2ray-core/v5/proxy/vmess/outbound"
	"github.com/v2fly/v2ray-core/v5/testing/servers/tcp"
)

func startTunnelTestServer(t *testing.T, banner string) (string, func()) {
	t.Helper()
	listener, err := stdnet.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func(conn stdnet.Conn) {
				defer conn.Close()
				_, _ = conn.Write([]byte(banner))
				_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
				buf := make([]byte, 64)
				for {
					n, err := conn.Read(buf)
					if err != nil {
						return
					}
					if _, err := conn.Write(buf[:n]); err != nil {
						return
					}
				}
			}(conn)
		}
	}()
	return listener.Addr().String(), func() { _ = listener.Close() }
}

func waitTunnelConnection(t *testing.T, forwardPort net.Port, wantBanner string) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		conn, err := stdnet.DialTimeout("tcp", "127.0.0.1:"+forwardPort.String(), time.Second)
		if err != nil {
			lastErr = err
			time.Sleep(200 * time.Millisecond)
			continue
		}
		_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
		banner := make([]byte, len(wantBanner))
		if _, err := conn.Read(banner); err != nil {
			lastErr = err
			_ = conn.Close()
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if string(banner) != wantBanner {
			lastErr = fmt.Errorf("banner mismatch: got %q want %q", banner, wantBanner)
			_ = conn.Close()
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if _, err := conn.Write([]byte("ping")); err != nil {
			lastErr = err
			_ = conn.Close()
			time.Sleep(200 * time.Millisecond)
			continue
		}
		echo := make([]byte, 4)
		if _, err := conn.Read(echo); err != nil {
			lastErr = err
			_ = conn.Close()
			time.Sleep(200 * time.Millisecond)
			continue
		}
		if string(echo) != "ping" {
			lastErr = fmt.Errorf("echo mismatch: got %q", echo)
			_ = conn.Close()
			time.Sleep(200 * time.Millisecond)
			continue
		}
		_ = conn.Close()
		return
	}
	t.Fatalf("tunnel forward port %s did not work: %v", forwardPort, lastErr)
}

func TestTunnelMultipleServicesBothDirections(t *testing.T) {
	tunnelID := protocol.NewID(uuid.New())
	tunnelPort := tcp.PickPort()
	key := bytes.Repeat([]byte{0x5a}, 32)
	authKey := base64.RawURLEncoding.EncodeToString(key)
	now := time.Now().Unix()
	tokenA, err := tunnel.SignToken(key, tunnel.TokenPayload{PairID: "pair-scenario", NodeID: "node-a", ExpiresAt: now + 3600})
	if err != nil {
		t.Fatal(err)
	}
	tokenB, err := tunnel.SignToken(key, tunnel.TokenPayload{PairID: "pair-scenario", NodeID: "node-b", ExpiresAt: now + 3600})
	if err != nil {
		t.Fatal(err)
	}

	targetA, closeA := startTunnelTestServer(t, "A")
	defer closeA()
	targetB, closeB := startTunnelTestServer(t, "B")
	defer closeB()
	forwardA := tcp.PickPort()
	forwardB := tcp.PickPort()
	tempDir := t.TempDir()
	revocationFile := filepath.Join(tempDir, "revoked")
	statusFile := filepath.Join(tempDir, "status.json")

	serverConfig := &core.Config{
		App: []*anypb.Any{
			serial.ToTypedMessage(&tunnel.Config{
				Role:              "server",
				AuthKey:           authKey,
				MaxPairs:          10,
				MaxNodesPerPair:   4,
				MaxStreamsPerNode: 32,
				RevocationFile:    revocationFile,
				StatusFile:        statusFile,
			}),
			serial.ToTypedMessage(&router.Config{
				Rule: []*router.RoutingRule{{
					InboundTag: []string{"tunnel-in"},
					TargetTag:  &router.RoutingRule_Tag{Tag: "tunnel"},
				}},
			}),
		},
		Inbound: []*core.InboundHandlerConfig{{
			Tag: "tunnel-in",
			ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{
				PortRange: net.SinglePortRange(tunnelPort),
				Listen:    net.NewIPOrDomain(net.LocalHostIP),
			}),
			ProxySettings: serial.ToTypedMessage(&inbound.Config{
				User: []*protocol.User{{
					Account: serial.ToTypedMessage(&vmess.Account{
						Id:      tunnelID.String(),
						AlterId: 0,
						SecuritySettings: &protocol.SecurityConfig{
							Type: protocol.SecurityType_AES128_GCM,
						},
					}),
				}},
			}),
		}},
		Outbound: []*core.OutboundHandlerConfig{{
			ProxySettings: serial.ToTypedMessage(&blackhole.Config{}),
		}},
	}

	newClientConfig := func(pair string, target string, service string, forward net.Port, peerService string) *core.Config {
		return &core.Config{
			App: []*anypb.Any{
				serial.ToTypedMessage(&tunnel.Config{
					Role:     "client",
					Pair:     pair,
					Outbound: "tunnel-out",
					Expose: []*tunnel.ExposeConfig{{
						Name:    service,
						Target:  target,
						Network: "tcp",
					}},
					Forwards: []*tunnel.ForwardConfig{{
						Name:    "forward-" + peerService,
						Service: peerService,
						Listen:  "127.0.0.1:" + forward.String(),
						Network: "tcp",
					}},
				}),
			},
			Outbound: []*core.OutboundHandlerConfig{{
				Tag: "tunnel-out",
				ProxySettings: serial.ToTypedMessage(&outbound.Config{
					Receiver: []*protocol.ServerEndpoint{{
						Address: net.NewIPOrDomain(net.LocalHostIP),
						Port:    uint32(tunnelPort),
						User: []*protocol.User{{
							Account: serial.ToTypedMessage(&vmess.Account{
								Id:      tunnelID.String(),
								AlterId: 0,
								SecuritySettings: &protocol.SecurityConfig{
									Type: protocol.SecurityType_AES128_GCM,
								},
							}),
						}},
					}},
				}),
			}},
		}
	}

	clientA := newClientConfig(tokenA, targetA, "svc-a", forwardA, "svc-b")
	clientB := newClientConfig(tokenB, targetB, "svc-b", forwardB, "svc-a")

	servers, err := InitializeServerConfigs(serverConfig, clientA, clientB)
	if err != nil {
		t.Fatal(err)
	}
	defer CloseAllServers(servers)

	waitTunnelConnection(t, forwardA, "B")
	waitTunnelConnection(t, forwardB, "A")

	if err := os.WriteFile(revocationFile, []byte("pair-scenario node-b\n"), 0600); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(8 * time.Second)
	for {
		data, err := os.ReadFile(statusFile)
		if err == nil {
			var status map[string]interface{}
			if json.Unmarshal(data, &status) == nil && status["revokedNodes"] == float64(1) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("revocation was not reflected in status file")
		}
		time.Sleep(200 * time.Millisecond)
	}
	deadline = time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := stdnet.DialTimeout("tcp", "127.0.0.1:"+forwardA.String(), time.Second)
		if err != nil {
			time.Sleep(200 * time.Millisecond)
			continue
		}
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		banner := make([]byte, 1)
		_, readErr := conn.Read(banner)
		_ = conn.Close()
		if readErr == nil {
			t.Fatal("revoked peer was still reachable")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func startTunnelUDPServer(t *testing.T) (string, func()) {
	t.Helper()
	conn, err := stdnet.ListenUDP("udp", &stdnet.UDPAddr{IP: stdnet.ParseIP("127.0.0.1"), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		buf := make([]byte, 65535)
		for {
			n, addr, err := conn.ReadFromUDP(buf)
			if err != nil {
				return
			}
			_, _ = conn.WriteToUDP(buf[:n], addr)
		}
	}()
	return conn.LocalAddr().String(), func() { _ = conn.Close() }
}

func TestTunnelUDPForward(t *testing.T) {
	tunnelID := protocol.NewID(uuid.New())
	tunnelPort := tcp.PickPort()
	key := bytes.Repeat([]byte{0x5b}, 32)
	authKey := base64.RawURLEncoding.EncodeToString(key)
	now := time.Now().Unix()
	tokenA, err := tunnel.SignToken(key, tunnel.TokenPayload{PairID: "pair-udp", NodeID: "node-a", ExpiresAt: now + 3600})
	if err != nil {
		t.Fatal(err)
	}
	tokenB, err := tunnel.SignToken(key, tunnel.TokenPayload{PairID: "pair-udp", NodeID: "node-b", ExpiresAt: now + 3600})
	if err != nil {
		t.Fatal(err)
	}
	target, closeTarget := startTunnelUDPServer(t)
	defer closeTarget()
	forwardPort := tcp.PickPort()

	serverConfig := &core.Config{
		App: []*anypb.Any{
			serial.ToTypedMessage(&tunnel.Config{
				Role:              "server",
				AuthKey:           authKey,
				MaxPairs:          10,
				MaxNodesPerPair:   4,
				MaxStreamsPerNode: 32,
			}),
			serial.ToTypedMessage(&router.Config{
				Rule: []*router.RoutingRule{{
					InboundTag: []string{"tunnel-in"},
					TargetTag:  &router.RoutingRule_Tag{Tag: "tunnel"},
				}},
			}),
		},
		Inbound: []*core.InboundHandlerConfig{{
			Tag: "tunnel-in",
			ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{
				PortRange: net.SinglePortRange(tunnelPort),
				Listen:    net.NewIPOrDomain(net.LocalHostIP),
			}),
			ProxySettings: serial.ToTypedMessage(&inbound.Config{
				User: []*protocol.User{{
					Account: serial.ToTypedMessage(&vmess.Account{
						Id:               tunnelID.String(),
						AlterId:          0,
						SecuritySettings: &protocol.SecurityConfig{Type: protocol.SecurityType_AES128_GCM},
					}),
				}},
			}),
		}},
		Outbound: []*core.OutboundHandlerConfig{{
			ProxySettings: serial.ToTypedMessage(&blackhole.Config{}),
		}},
	}

	newClient := func(token string, expose []*tunnel.ExposeConfig, forwards []*tunnel.ForwardConfig) *core.Config {
		return &core.Config{
			App: []*anypb.Any{
				serial.ToTypedMessage(&tunnel.Config{
					Role:     "client",
					Pair:     token,
					Outbound: "tunnel-out",
					Expose:   expose,
					Forwards: forwards,
				}),
			},
			Outbound: []*core.OutboundHandlerConfig{{
				Tag: "tunnel-out",
				ProxySettings: serial.ToTypedMessage(&outbound.Config{
					Receiver: []*protocol.ServerEndpoint{{
						Address: net.NewIPOrDomain(net.LocalHostIP),
						Port:    uint32(tunnelPort),
						User: []*protocol.User{{
							Account: serial.ToTypedMessage(&vmess.Account{
								Id:               tunnelID.String(),
								AlterId:          0,
								SecuritySettings: &protocol.SecurityConfig{Type: protocol.SecurityType_AES128_GCM},
							}),
						}},
					}},
				}),
			}},
		}
	}

	clientA := newClient(tokenA, nil, []*tunnel.ForwardConfig{{
		Name:    "forward-udp",
		Service: "udp-echo",
		Listen:  "127.0.0.1:" + forwardPort.String(),
		Network: "udp",
	}})
	clientB := newClient(tokenB, []*tunnel.ExposeConfig{{
		Name:    "udp-echo",
		Target:  target,
		Network: "udp",
	}}, nil)

	servers, err := InitializeServerConfigs(serverConfig, clientA, clientB)
	if err != nil {
		t.Fatal(err)
	}
	defer CloseAllServers(servers)

	conn, err := stdnet.DialUDP("udp", nil, &stdnet.UDPAddr{IP: stdnet.ParseIP("127.0.0.1"), Port: int(forwardPort)})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	deadline := time.Now().Add(15 * time.Second)
	for {
		_ = conn.SetDeadline(time.Now().Add(500 * time.Millisecond))
		if _, err := conn.Write([]byte("udp-ping")); err == nil {
			buf := make([]byte, 32)
			if n, err := conn.Read(buf); err == nil && string(buf[:n]) == "udp-ping" {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("UDP datagram did not round-trip through tunnel")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func newTunnelScenarioServerConfig(tunnelID string, relayPort, tunnelPort net.Port, authKey string) *core.Config {
	_ = relayPort
	return &core.Config{
		App: []*anypb.Any{
			serial.ToTypedMessage(&tunnel.Config{
				Role:              "server",
				AuthKey:           authKey,
				MaxPairs:          10,
				MaxNodesPerPair:   4,
				MaxStreamsPerNode: 32,
			}),
			serial.ToTypedMessage(&router.Config{
				Rule: []*router.RoutingRule{{
					InboundTag: []string{"tunnel-in"},
					TargetTag:  &router.RoutingRule_Tag{Tag: "tunnel"},
				}},
			}),
		},
		Inbound: []*core.InboundHandlerConfig{{
			Tag: "tunnel-in",
			ReceiverSettings: serial.ToTypedMessage(&proxyman.ReceiverConfig{
				PortRange: net.SinglePortRange(tunnelPort),
				Listen:    net.NewIPOrDomain(net.LocalHostIP),
			}),
			ProxySettings: serial.ToTypedMessage(&inbound.Config{
				User: []*protocol.User{{
					Account: serial.ToTypedMessage(&vmess.Account{
						Id:               tunnelID,
						AlterId:          0,
						SecuritySettings: &protocol.SecurityConfig{Type: protocol.SecurityType_AES128_GCM},
					}),
				}},
			}),
		}},
		Outbound: []*core.OutboundHandlerConfig{{
			ProxySettings: serial.ToTypedMessage(&blackhole.Config{}),
		}},
	}
}

func newTunnelScenarioOutbound(tunnelID string, tunnelPort net.Port) *core.OutboundHandlerConfig {
	return &core.OutboundHandlerConfig{
		Tag: "tunnel-out",
		ProxySettings: serial.ToTypedMessage(&outbound.Config{
			Receiver: []*protocol.ServerEndpoint{{
				Address: net.NewIPOrDomain(net.LocalHostIP),
				Port:    uint32(tunnelPort),
				User: []*protocol.User{{
					Account: serial.ToTypedMessage(&vmess.Account{
						Id:               tunnelID,
						AlterId:          0,
						SecuritySettings: &protocol.SecurityConfig{Type: protocol.SecurityType_AES128_GCM},
					}),
				}},
			}},
		}),
	}
}

func TestTunnelMultiplePairsInOneClientProcess(t *testing.T) {
	tunnelID := protocol.NewID(uuid.New())
	tunnelPort := tcp.PickPort()
	key := bytes.Repeat([]byte{0x5c}, 32)
	authKey := base64.RawURLEncoding.EncodeToString(key)
	now := time.Now().Unix()
	sign := func(pairID, nodeID string) string {
		token, err := tunnel.SignToken(key, tunnel.TokenPayload{PairID: pairID, NodeID: nodeID, ExpiresAt: now + 3600})
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	tokenM1 := sign("pair-one", "multi-1")
	tokenB := sign("pair-one", "peer-b")
	tokenM2 := sign("pair-two", "multi-2")
	tokenC := sign("pair-two", "peer-c")

	targetB, closeB := startTunnelTestServer(t, "B")
	defer closeB()
	targetC, closeC := startTunnelTestServer(t, "C")
	defer closeC()
	forwardB := tcp.PickPort()
	forwardC := tcp.PickPort()

	serverConfig := newTunnelScenarioServerConfig(tunnelID.String(), 0, tunnelPort, authKey)
	statusFile := filepath.Join(t.TempDir(), "client-status.json")
	multiClient := &core.Config{
		App: []*anypb.Any{
			serial.ToTypedMessage(&tunnel.Config{
				Role:       "client",
				Outbound:   "tunnel-out",
				StatusFile: statusFile,
				Pairs: []*tunnel.PairConfig{
					{Pair: tokenM1, Forwards: []*tunnel.ForwardConfig{{Name: "to-b", Service: "svc-b", Listen: "127.0.0.1:" + forwardB.String(), Network: "tcp"}}},
					{Pair: tokenM2, Forwards: []*tunnel.ForwardConfig{{Name: "to-c", Service: "svc-c", Listen: "127.0.0.1:" + forwardC.String(), Network: "tcp"}}},
				},
			}),
		},
		Outbound: []*core.OutboundHandlerConfig{newTunnelScenarioOutbound(tunnelID.String(), tunnelPort)},
	}
	newPeer := func(token, service, target string) *core.Config {
		return &core.Config{
			App: []*anypb.Any{
				serial.ToTypedMessage(&tunnel.Config{
					Role:     "client",
					Pair:     token,
					Outbound: "tunnel-out",
					Expose:   []*tunnel.ExposeConfig{{Name: service, Target: target, Network: "tcp"}},
				}),
			},
			Outbound: []*core.OutboundHandlerConfig{newTunnelScenarioOutbound(tunnelID.String(), tunnelPort)},
		}
	}
	clientB := newPeer(tokenB, "svc-b", targetB)
	clientC := newPeer(tokenC, "svc-c", targetC)

	servers, err := InitializeServerConfigs(serverConfig, multiClient, clientB, clientC)
	if err != nil {
		t.Fatal(err)
	}
	defer CloseAllServers(servers)

	waitTunnelConnection(t, forwardB, "B")
	waitTunnelConnection(t, forwardC, "C")

	deadline := time.Now().Add(8 * time.Second)
	for {
		data, err := os.ReadFile(statusFile)
		if err == nil {
			var status struct {
				Role  string `json:"role"`
				Pairs []struct {
					PairID           string `json:"pairId"`
					NodeID           string `json:"nodeId"`
					ForwardConnected bool   `json:"forwardConnected"`
					TotalStreams     uint64 `json:"totalStreams"`
					BytesDown        uint64 `json:"bytesDown"`
					FirstByteSamples uint64 `json:"firstByteSamples"`
				} `json:"pairs"`
				Listeners []struct {
					Listen string `json:"listen"`
				} `json:"listeners"`
			}
			if json.Unmarshal(data, &status) == nil && status.Role == "client" && len(status.Pairs) == 2 && status.Pairs[0].ForwardConnected && status.Pairs[1].ForwardConnected && len(status.Listeners) == 2 && status.Pairs[0].TotalStreams >= 1 && status.Pairs[1].TotalStreams >= 1 && status.Pairs[0].BytesDown > 0 && status.Pairs[1].BytesDown > 0 && status.Pairs[0].FirstByteSamples >= 1 && status.Pairs[1].FirstByteSamples >= 1 {
				return
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("client status did not report two connected pairs: %s", string(data))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

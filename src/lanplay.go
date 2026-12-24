package main

import (
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// LAN discovery and player profiles for the Android build.
//
// A player who hosts a netplay game announces it with a small UDP broadcast every
// half second and answers "join" notes from guests. A player who opens the join
// list listens for those announcements for a moment and shows every host it hears.
// When a guest joins, it first sends its profile (name and color) to the host and
// gets the host's profile back, so both sides know each other's name.
// The actual game connection is the normal Ikemen GO netplay one.

const (
	lanDiscoveryPort = 7455
	lanMagic         = "IKEMEN-GO-LAN2"
)

type lanProfile struct {
	Name  string
	Color int
}

type lanHost struct {
	IP string
	lanProfile
}

var (
	lanMu   sync.Mutex
	lanStop chan struct{}
	lanPeer *lanProfile
)

// lanCleanName keeps only plain characters and at most 12 of them.
func lanCleanName(s string) string {
	out := make([]byte, 0, 12)
	for i := 0; i < len(s) && len(out) < 12; i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == ' ' || c == '_' || c == '-' || c == '.' {
			out = append(out, c)
		}
	}
	name := strings.TrimSpace(string(out))
	if name == "" {
		name = "Player"
	}
	return name
}

func lanEncode(kind string, p lanProfile) []byte {
	return []byte(lanMagic + "|" + kind + "|" + lanCleanName(p.Name) + "|" + strconv.Itoa(p.Color))
}

func lanDecode(b []byte) (string, lanProfile, bool) {
	parts := strings.Split(string(b), "|")
	if len(parts) != 4 || parts[0] != lanMagic {
		return "", lanProfile{}, false
	}
	color, err := strconv.Atoi(parts[3])
	if err != nil {
		color = 1
	}
	return parts[1], lanProfile{Name: lanCleanName(parts[2]), Color: color}, true
}

// lanBroadcastAddrs lists where an announcement should be sent: the global
// broadcast address plus the broadcast address of every active IPv4 interface.
func lanBroadcastAddrs() []*net.UDPAddr {
	addrs := []*net.UDPAddr{{IP: net.IPv4bcast, Port: lanDiscoveryPort}}
	ifaces, err := net.Interfaces()
	if err != nil {
		return addrs
	}
	for _, ifc := range ifaces {
		if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagBroadcast == 0 {
			continue
		}
		list, err := ifc.Addrs()
		if err != nil {
			continue
		}
		for _, a := range list {
			ipn, ok := a.(*net.IPNet)
			if !ok {
				continue
			}
			ip4 := ipn.IP.To4()
			if ip4 == nil {
				continue
			}
			mask := ipn.Mask
			if len(mask) == net.IPv6len {
				mask = mask[12:]
			}
			if len(mask) != net.IPv4len {
				continue
			}
			bc := make(net.IP, net.IPv4len)
			for i := 0; i < net.IPv4len; i++ {
				bc[i] = ip4[i] | ^mask[i]
			}
			addrs = append(addrs, &net.UDPAddr{IP: bc, Port: lanDiscoveryPort})
		}
	}
	return addrs
}

// lanAnnounceStart starts announcing this device as a host until lanAnnounceStop is called.
func lanAnnounceStart(self lanProfile) {
	lanAnnounceStop()
	stop := make(chan struct{})
	lanMu.Lock()
	lanStop = stop
	lanPeer = nil
	lanMu.Unlock()
	go lanBroadcastLoop(stop, self)
	go lanListenLoop(stop, self)
}

func lanBroadcastLoop(stop chan struct{}, self lanProfile) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return
	}
	defer conn.Close()
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		msg := lanEncode("A", self)
		for _, a := range lanBroadcastAddrs() {
			conn.WriteToUDP(msg, a)
		}
		select {
		case <-stop:
			return
		case <-ticker.C:
		}
	}
}

// lanListenLoop receives the profiles of guests and answers with the host profile.
func lanListenLoop(stop chan struct{}, self lanProfile) {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: lanDiscoveryPort})
	if err != nil {
		return
	}
	defer conn.Close()
	go func() {
		<-stop
		conn.Close()
	}()
	buf := make([]byte, 256)
	for {
		n, from, err := conn.ReadFromUDP(buf)
		if err != nil {
			return
		}
		kind, p, ok := lanDecode(buf[:n])
		if !ok || kind != "J" {
			continue
		}
		lanMu.Lock()
		lanPeer = &lanProfile{Name: p.Name, Color: p.Color}
		lanMu.Unlock()
		conn.WriteToUDP(lanEncode("R", self), from)
	}
}

// lanAnnounceStop stops the announcement, if one is running.
func lanAnnounceStop() {
	lanMu.Lock()
	defer lanMu.Unlock()
	if lanStop != nil {
		close(lanStop)
		lanStop = nil
	}
}

// lanScanHosts listens for host announcements for the given time (in milliseconds).
func lanScanHosts(ms int) []lanHost {
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: lanDiscoveryPort})
	if err != nil {
		return nil
	}
	defer conn.Close()
	conn.SetReadDeadline(time.Now().Add(time.Duration(ms) * time.Millisecond))
	seen := map[string]bool{}
	hosts := []lanHost{}
	buf := make([]byte, 256)
	for {
		n, from, err := conn.ReadFromUDP(buf)
		if err != nil {
			break
		}
		kind, p, ok := lanDecode(buf[:n])
		if !ok || kind != "A" {
			continue
		}
		ip := from.IP.String()
		if !seen[ip] {
			seen[ip] = true
			hosts = append(hosts, lanHost{IP: ip, lanProfile: p})
		}
	}
	return hosts
}

// lanExchange sends our profile to the host at ip and waits for the host profile.
func lanExchange(ip string, self lanProfile, ms int) bool {
	lanMu.Lock()
	lanPeer = nil
	lanMu.Unlock()
	addr, err := net.ResolveUDPAddr("udp4", net.JoinHostPort(ip, strconv.Itoa(lanDiscoveryPort)))
	if err != nil {
		return false
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4zero, Port: 0})
	if err != nil {
		return false
	}
	defer conn.Close()
	deadline := time.Now().Add(time.Duration(ms) * time.Millisecond)
	buf := make([]byte, 256)
	for time.Now().Before(deadline) {
		conn.WriteToUDP(lanEncode("J", self), addr)
		conn.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		for {
			n, _, err := conn.ReadFromUDP(buf)
			if err != nil {
				break
			}
			kind, p, ok := lanDecode(buf[:n])
			if ok && kind == "R" {
				lanMu.Lock()
				lanPeer = &lanProfile{Name: p.Name, Color: p.Color}
				lanMu.Unlock()
				return true
			}
		}
	}
	return false
}

// lanPeerInfo returns the profile of the other player, if we know it.
func lanPeerInfo() (lanProfile, bool) {
	lanMu.Lock()
	defer lanMu.Unlock()
	if lanPeer == nil {
		return lanProfile{}, false
	}
	return *lanPeer, true
}

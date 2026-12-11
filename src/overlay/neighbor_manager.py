import socket
import threading
import time
import sys
import os
from typing import Dict, Tuple, Optional

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "../..")))
from src.common.protocol import (
    send_msg, recv_msg,
    MSG_HELLO, MSG_HELLO_ACK, MSG_HELLO_REJECT,
    MSG_PING, MSG_PONG,
    MSG_ROUTING_UPDATE,
    MSG_JOIN_STREAM, MSG_JOIN_ACK, MSG_LEAVE_STREAM
)
from src.overlay.routing import RoutingTable

# Penalização base por salto no overlay (desempata caminhos com menos saltos sob jitter)
HOP_COST_MS = 5.0


class NeighborManager:
    def __init__(self, node_id: str, role: str, control_port: int, routing_table: RoutingTable):
        self.node_id = node_id
        self.role = role  # "node" ou "server"
        self.control_port = control_port
        self.routing_table = routing_table

        self.active_neighbors: Dict[str, dict] = {}
        self.sockets_map: Dict[socket.socket, str] = {}
        self.lock = threading.Lock()

        self.running = False
        self.ping_seq = 0

    def add_known_contacts(self, peers: list):
        """Conecta-se aos vizinhos devolvidos pelo Bootstrapper."""
        for peer in peers:
            peer_id, ip, port = peer[0], peer[1], peer[2]
            if peer_id == self.node_id:
                continue

            with self.lock:
                if peer_id in self.active_neighbors:
                    continue
            threading.Thread(
                target=self._connect_to_peer, args=(peer_id, ip, port, False), daemon=True
            ).start()

    def _connect_to_peer(self, peer_id: str, ip: str, port: int, is_backup: bool = False):
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(4.0)
            sock.connect((ip, port))
            sock.settimeout(None)

            send_msg(sock, {
                "type": MSG_HELLO,
                "node_id": self.node_id,
                "role": self.role,
                "control_port": self.control_port,
                "is_backup": is_backup
            })

            reply = recv_msg(sock)
            if reply and reply.get("type") == MSG_HELLO_ACK:
                peer_role = reply.get("role", "node")
                self._register_neighbor(peer_id, sock, (ip, port), peer_role, is_backup=is_backup)
                tag = " (emergência/avô)" if is_backup else ""
                print(f"[{self.node_id}:{self.role}] Vizinhança estabelecida{tag} com {peer_id} ({peer_role} em {ip}:{port}).")
                self._send_routing_update_to(peer_id)
                self._listen_to_peer(sock, peer_id)
            else:
                sock.close()
        except Exception:
            pass

    def handle_incoming_connection(self, client_sock: socket.socket, addr: Tuple[str, int]):
        try:
            client_sock.settimeout(5.0)
            msg = recv_msg(client_sock)
            client_sock.settimeout(None)

            if not msg or msg.get("type") != MSG_HELLO:
                client_sock.close()
                return

            peer_id = msg.get("node_id")
            peer_role = msg.get("role", "node")
            peer_cport = msg.get("control_port", 0)
            is_backup = msg.get("is_backup", False)

            # Servidores nunca atendem clientes diretamente
            if self.role == "server" and peer_role == "client":
                send_msg(client_sock, {
                    "type": MSG_HELLO_REJECT,
                    "reason": "Servidores apenas atendem nós de infraestrutura (ONodes)."
                })
                client_sock.close()
                return

            send_msg(client_sock, {
                "type": MSG_HELLO_ACK,
                "node_id": self.node_id,
                "role": self.role
            })

            peer_effective_addr = (addr[0], peer_cport)
            self._register_neighbor(peer_id, client_sock, peer_effective_addr, peer_role, is_backup=is_backup)
            tag = " (emergência/avô)" if is_backup else ""
            print(f"[{self.node_id}:{self.role}] Vizinhança aceite{tag} com {peer_id} ({peer_role} em {addr[0]}:{peer_cport}).")
            self._send_routing_update_to(peer_id)
            self._listen_to_peer(client_sock, peer_id)

        except Exception:
            client_sock.close()

    def _register_neighbor(
        self,
        peer_id: str,
        sock: socket.socket,
        addr: Tuple[str, int],
        peer_role: str,
        is_backup: bool = False
    ):
        with self.lock:
            self.active_neighbors[peer_id] = {
                "sock": sock,
                "addr": addr,
                "role": peer_role,
                "rtt": 1.0,
                "rtt_var": 1.0,
                "pong_count": 0,
                "is_backup": is_backup,
                "last_seen": time.time(),
                "pending_pings": {},
                "missed_pings": 0
            }
            self.sockets_map[sock] = peer_id

    def _listen_to_peer(self, sock: socket.socket, peer_id: str):
        while self.running:
            try:
                msg = recv_msg(sock)
                if not msg:
                    break

                with self.lock:
                    if peer_id in self.active_neighbors:
                        self.active_neighbors[peer_id]["last_seen"] = time.time()
                        self.active_neighbors[peer_id]["missed_pings"] = 0

                self._process_message(msg, peer_id, sock)
            except Exception:
                break

        self._unregister_neighbor(peer_id, sock)

    def _get_grandparent_for_flow(self, flow_id: str, target_role: str) -> Optional[dict]:
        """Obtém o contacto do pai normal atual de flow_id para enviar como avô ao filho."""
        with self.routing_table.lock:
            entry = self.routing_table.routes.get(flow_id)
            parent_id = entry.parent if entry and entry.cost < float("inf") else None

        if not parent_id:
            return None

        with self.lock:
            p_info = self.active_neighbors.get(parent_id)
            if not p_info:
                return None
            # Nunca propaga uma ligação temporária de backup como avô (evita bisavós)
            if p_info.get("is_backup", False):
                return None
            p_role = p_info.get("role", "node")
            p_ip, p_cport = p_info["addr"]

        # Clientes nunca se ligam diretamente a servidores
        if target_role == "client" and p_role == "server":
            return None
        if p_cport <= 0:
            return None

        return {"id": parent_id, "ip": p_ip, "port": p_cport, "role": p_role}

    def _cleanup_unused_backups(self):
        """Fecha ligações temporárias de backup quando a rota normal já foi restaurada."""
        with self.lock:
            backup_peers = [
                (pid, pdata["sock"])
                for pid, pdata in self.active_neighbors.items()
                if pdata.get("is_backup", False)
            ]
        if not backup_peers:
            return

        with self.routing_table.lock:
            used_parents = {e.parent for e in self.routing_table.routes.values() if e.parent}
            used_children = set()
            for e in self.routing_table.routes.values():
                used_children.update(e.children)

        for pid, sock in backup_peers:
            if pid not in used_parents and pid not in used_children:
                print(f"[{self.node_id}] [BACKUP-AVÔ] Rota normal restaurada. A encerrar ligação temporária com {pid}...")
                self._unregister_neighbor(pid, sock)

    def _process_message(self, msg: dict, peer_id: str, sock: socket.socket):
        m_type = msg.get("type")

        if m_type == MSG_PING:
            send_msg(sock, {
                "type": MSG_PONG,
                "node_id": self.node_id,
                "ping_id": msg.get("ping_id")
            })

        elif m_type == MSG_PONG:
            ping_id = msg.get("ping_id")
            now = time.time()
            with self.lock:
                pdata = self.active_neighbors.get(peer_id)
                if pdata:
                    t_send = pdata["pending_pings"].pop(ping_id, None) if ping_id is not None else None
                    if ping_id is not None:
                        pdata["pending_pings"] = {
                            k: v for k, v in pdata["pending_pings"].items() if k > ping_id
                        }

                    if t_send is not None:
                        instant_rtt = max(0.2, (now - t_send) * 1000.0)
                        pdata["pong_count"] = pdata.get("pong_count", 0) + 1
                        if pdata["pong_count"] <= 3:
                            if pdata["pong_count"] == 1:
                                pdata["rtt"] = instant_rtt
                            else:
                                pdata["rtt"] = min(pdata["rtt"], instant_rtt)
                            pdata["rtt_var"] = pdata["rtt"] / 2.0
                        else:
                            srtt = pdata["rtt"]
                            rttvar = pdata["rtt_var"]
                            pdata["rtt_var"] = (0.75 * rttvar) + (0.25 * abs(srtt - instant_rtt))
                            pdata["rtt"] = (0.85 * srtt) + (0.15 * instant_rtt)

        elif m_type == MSG_ROUTING_UPDATE:
            if self.role == "server":
                return

            routes = msg.get("routes", {})
            grandparents = msg.get("grandparents", {})
            changed = False

            with self.lock:
                p_info = self.active_neighbors.get(peer_id)
                peer_rtt = p_info["rtt"] if p_info else 1.0
                is_backup_nb = p_info.get("is_backup", False) if p_info else False

            for fid, advertised_cost in routes.items():
                total_cost = None if advertised_cost is None else (advertised_cost + peer_rtt + HOP_COST_MS)

                with self.routing_table.lock:
                    cur_entry = self.routing_table.routes.get(fid)
                    cur_parent = cur_entry.parent if cur_entry else None
                with self.lock:
                    cur_parent_is_backup = (
                        self.active_neighbors.get(cur_parent, {}).get("is_backup", False)
                        if cur_parent else False
                    )

                result = self.routing_table.update_route(
                    fid, total_cost, peer_id,
                    is_backup_neighbor=is_backup_nb,
                    current_parent_is_backup=cur_parent_is_backup
                )

                # Atualiza ou limpa o avô com base no pai ativo atual
                with self.routing_table.lock:
                    active_parent = self.routing_table.routes[fid].parent if fid in self.routing_table.routes else None
                if active_parent == peer_id:
                    gp = grandparents.get(fid)
                    if gp and gp.get("id") == self.node_id:
                        gp = None
                    self.routing_table.set_grandparent(fid, gp)

                if result.route_changed:
                    changed = True
                    if result.old_parent != result.new_parent:
                        cost_str = f"{total_cost:.1f}ms" if total_cost is not None else "INFINITO"
                        via_str = result.new_parent if result.new_parent else peer_id
                        print(f"[{self.node_id}] [ROTA ATUALIZADA] Stream {fid} via {via_str} (custo: {cost_str})")

                if result.needs_switchover:
                    print(f"[{self.node_id}] [SWITCHOVER] Rota de {fid} migrada: {result.old_parent} -> {result.new_parent}")
                    if result.new_parent:
                        self.send_to_neighbor(result.new_parent, {
                            "type": MSG_JOIN_STREAM,
                            "flow_id": fid,
                            "requester_id": self.node_id
                        })
                    if result.old_parent:
                        self.send_to_neighbor(result.old_parent, {
                            "type": MSG_LEAVE_STREAM,
                            "flow_id": fid,
                            "requester_id": self.node_id
                        })

            if changed:
                self.broadcast_routing_updates()
                self._cleanup_unused_backups()

        elif m_type == MSG_JOIN_STREAM:
            flow_id = msg.get("flow_id")
            requester_id = msg.get("requester_id", peer_id)

            needs_upstream_join, parent_id = self.routing_table.add_child_to_stream(flow_id, requester_id)

            with self.routing_table.lock:
                total_children = len(self.routing_table.routes[flow_id].children) if flow_id in self.routing_table.routes else 0

            print(f"[{self.node_id}] [MULTICAST] Filho {requester_id} adicionado ao fluxo {flow_id}. Total filhos: {total_children}")

            if self.role == "server":
                print(f"[{self.node_id}] [STREAM ATIVO] A emitir {flow_id} para {requester_id}.")
            elif needs_upstream_join and parent_id:
                print(f"[{self.node_id}] A propagar JOIN de {flow_id} em direção a {parent_id}...")
                self.send_to_neighbor(parent_id, {
                    "type": MSG_JOIN_STREAM,
                    "flow_id": flow_id,
                    "requester_id": self.node_id
                })
            else:
                print(f"[{self.node_id}] [GRAFTING] Tronco partilhado para {flow_id}. Ramo ativado sem novo pedido a montante.")

            with self.lock:
                peer_role = self.active_neighbors.get(peer_id, {}).get("role", "node")
            gp_info = self._get_grandparent_for_flow(flow_id, peer_role)

            send_msg(sock, {
                "type": MSG_JOIN_ACK,
                "flow_id": flow_id,
                "grandparent": gp_info
            })

        elif m_type == MSG_LEAVE_STREAM:
            flow_id = msg.get("flow_id")
            requester_id = msg.get("requester_id", peer_id)

            needs_prune, parent_id = self.routing_table.remove_child_from_stream(flow_id, requester_id)

            with self.routing_table.lock:
                rem_children = len(self.routing_table.routes[flow_id].children) if flow_id in self.routing_table.routes else 0

            print(f"[{self.node_id}] [MULTICAST] Filho {requester_id} removido de {flow_id}. Restantes: {rem_children}")

            if needs_prune and parent_id:
                print(f"[{self.node_id}] [PRUNING] Sem mais filhos para {flow_id}. A desativar ramo junto de {parent_id}...")
                self.send_to_neighbor(parent_id, {
                    "type": MSG_LEAVE_STREAM,
                    "flow_id": flow_id,
                    "requester_id": self.node_id
                })

    def send_to_neighbor(self, peer_id: str, msg: dict) -> bool:
        with self.lock:
            peer_info = self.active_neighbors.get(peer_id)
            if not peer_info:
                return False
            sock = peer_info["sock"]
        try:
            send_msg(sock, msg)
            return True
        except Exception:
            return False

    def _build_routing_payload(self, target_peer_id: str, target_role: str) -> dict:
        routes = self.routing_table.get_exportable_routes(target_peer_id)
        grandparents = {}
        for fid, cost in routes.items():
            if cost is not None:
                gp = self._get_grandparent_for_flow(fid, target_role)
                if gp and gp["id"] != target_peer_id:
                    grandparents[fid] = gp

        return {
            "type": MSG_ROUTING_UPDATE,
            "routes": routes,
            "grandparents": grandparents
        }

    def _send_routing_update_to(self, peer_id: str):
        with self.lock:
            peer_info = self.active_neighbors.get(peer_id)
            if not peer_info:
                return
            target_role = peer_info.get("role", "node")

        payload = self._build_routing_payload(peer_id, target_role)
        self.send_to_neighbor(peer_id, payload)

    def broadcast_routing_updates(self):
        with self.lock:
            recipients = [
                (pid, pdata["sock"], pdata.get("role", "node"))
                for pid, pdata in self.active_neighbors.items()
            ]

        for pid, sock, role in recipients:
            payload = self._build_routing_payload(pid, role)
            try:
                send_msg(sock, payload)
            except Exception:
                pass

    def _unregister_neighbor(self, peer_id: str, sock: socket.socket):
        with self.lock:
            if peer_id not in self.active_neighbors:
                return
            del self.active_neighbors[peer_id]
            if sock in self.sockets_map:
                del self.sockets_map[sock]

        try:
            sock.close()
        except Exception:
            pass

        print(f"[{self.node_id}] Vizinho {peer_id} desconectado.")

        prune_actions, backup_targets = self.routing_table.remove_neighbor(peer_id)
        for flow_id, (needs_prune, upstream_parent) in prune_actions.items():
            if needs_prune and upstream_parent:
                print(f"[{self.node_id}] [PRUNING] Nó {peer_id} caiu. Sem mais filhos para {flow_id}. A podar em {upstream_parent}...")
                self.send_to_neighbor(upstream_parent, {
                    "type": MSG_LEAVE_STREAM,
                    "flow_id": flow_id,
                    "requester_id": self.node_id
                })

        # Se o único pai caiu, tenta ligar-se diretamente ao nó avô conhecido
        connected_backups = set()
        for flow_id, gp in backup_targets:
            gp_id = gp["id"]
            if gp_id in connected_backups:
                continue
            with self.lock:
                already_connected = gp_id in self.active_neighbors
            if not already_connected:
                connected_backups.add(gp_id)
                print(f"[{self.node_id}] [BACKUP-AVÔ] Único pai ({peer_id}) para {flow_id} caiu. A ligar ao avô {gp_id} ({gp['ip']}:{gp['port']})...")
                threading.Thread(
                    target=self._connect_to_peer,
                    args=(gp_id, gp["ip"], gp["port"], True),
                    daemon=True
                ).start()

        self.broadcast_routing_updates()

    def heartbeat_and_maintenance_loop(self):
        while self.running:
            time.sleep(1.5)
            now = time.time()
            dead_peers = []

            with self.lock:
                self.ping_seq += 1
                seq = self.ping_seq
                active_list = list(self.active_neighbors.items())

            for pid, pdata in active_list:
                with self.lock:
                    if pid not in self.active_neighbors:
                        continue
                    srtt_sec = pdata["rtt"] / 1000.0
                    rttvar_sec = pdata["rtt_var"] / 1000.0
                    rto_sec = max(3.0, srtt_sec + 4.0 * rttvar_sec)
                    dead_threshold = max(12.0, rto_sec * 4.0)

                    expired_pings = [
                        k for k, ts in pdata["pending_pings"].items()
                        if (now - ts) > rto_sec
                    ]
                    pdata["missed_pings"] = len(expired_pings)

                    silence_duration = now - pdata["last_seen"]
                    if silence_duration > dead_threshold and pdata["missed_pings"] >= 3:
                        dead_peers.append((pid, pdata["sock"], silence_duration, dead_threshold))
                        continue

                    pdata["pending_pings"][seq] = now
                    sock = pdata["sock"]

                try:
                    send_msg(sock, {"type": MSG_PING, "ping_id": seq})
                except Exception:
                    dead_peers.append((pid, sock, 0.0, 0.0))

            for pid, sock, silence, thresh in dead_peers:
                if silence > 0:
                    print(f"[{self.node_id}] [TIMEOUT ADAPTATIVO] {pid} sem resposta há {silence:.1f}s (limite: {thresh:.1f}s).")
                self._unregister_neighbor(pid, sock)

            self.broadcast_routing_updates()
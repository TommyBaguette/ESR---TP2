import threading
from typing import Dict, Set, Optional, Tuple, NamedTuple

# Margem de histerese: nova rota só é adotada se for pelo menos 15% melhor
HYSTERESIS_FACTOR = 0.85


class RouteUpdateResult(NamedTuple):
    route_changed: bool
    needs_switchover: bool
    old_parent: Optional[str]
    new_parent: Optional[str]


class RouteEntry:
    def __init__(self, flow_id: str, cost: float, parent: Optional[str]):
        self.flow_id = flow_id
        self.cost = cost                        # Custo acumulado em RTT (ms)
        self.parent = parent                    # Vizinho a montante atual
        self.children: Set[str] = set()         # Vizinhos a jusante subscritos
        self.is_active = False                  # True se houver filhos a consumir
        self.candidates: Dict[str, float] = {}  # Custos conhecidos por vizinho
        self.grandparent: Optional[dict] = None # {"id", "ip", "port", "role"} se só houver 1 pai


class RoutingTable:
    def __init__(self, my_id: str):
        self.my_id = my_id
        self.routes: Dict[str, RouteEntry] = {}
        self.lock = threading.Lock()

    def register_local_stream(self, flow_id: str):
        with self.lock:
            entry = RouteEntry(flow_id, cost=0.0, parent=None)
            entry.is_active = True
            self.routes[flow_id] = entry

    def set_grandparent(self, flow_id: str, gp_info: Optional[dict]):
        """Guarda o contacto do avô apenas se existir no máximo 1 pai candidato."""
        with self.lock:
            entry = self.routes.get(flow_id)
            if not entry:
                return
            if len(entry.candidates) <= 1 and gp_info:
                entry.grandparent = gp_info
            elif len(entry.candidates) > 1:
                entry.grandparent = None

    def update_route(self, flow_id: str, cost_via_neighbor: Optional[float], neighbor_id: str) -> RouteUpdateResult:
        """
        Avalia o vetor de distâncias com métrica de RTT e histerese.
        cost_via_neighbor=None indica que o vizinho perdeu acesso ao fluxo.
        """
        with self.lock:
            # Vizinho perdeu a rota para este fluxo
            if cost_via_neighbor is None or cost_via_neighbor == float("inf"):
                entry = self.routes.get(flow_id)
                if not entry or (entry.cost == 0.0 and entry.parent is None):
                    return RouteUpdateResult(False, False, None, None)

                entry.candidates.pop(neighbor_id, None)
                if len(entry.candidates) > 1:
                    entry.grandparent = None

                if entry.parent == neighbor_id:
                    if entry.candidates:
                        best_nb, best_cost = min(entry.candidates.items(), key=lambda x: x[1])
                        entry.parent = best_nb
                        entry.cost = best_cost
                        return RouteUpdateResult(True, entry.is_active, neighbor_id, best_nb)
                    else:
                        entry.parent = None
                        entry.cost = float("inf")
                        return RouteUpdateResult(True, False, neighbor_id, None)
                return RouteUpdateResult(False, False, None, None)

            if flow_id not in self.routes:
                entry = RouteEntry(flow_id, cost=cost_via_neighbor, parent=neighbor_id)
                entry.candidates[neighbor_id] = cost_via_neighbor
                self.routes[flow_id] = entry
                return RouteUpdateResult(True, False, None, neighbor_id)

            current = self.routes[flow_id]

            # Fontes de vídeo locais ignoram rotas externas
            if current.cost == 0.0 and current.parent is None:
                return RouteUpdateResult(False, False, None, None)

            current.candidates[neighbor_id] = cost_via_neighbor
            if len(current.candidates) > 1:
                current.grandparent = None

            # Caso 0: Recuperação após queda do pai anterior
            if current.parent is None:
                current.parent = neighbor_id
                current.cost = cost_via_neighbor
                return RouteUpdateResult(True, current.is_active, None, neighbor_id)

            # Caso 1: Atualização vinda do pai atual (ignora micro-oscilações <= 2.0ms)
            if current.parent == neighbor_id:
                if abs(current.cost - cost_via_neighbor) > 2.0:
                    current.cost = cost_via_neighbor
                    return RouteUpdateResult(True, False, None, None)
                return RouteUpdateResult(False, False, None, None)

            # Caso 2: Novo candidato a pai (aplica histerese de 15%)
            if cost_via_neighbor < (current.cost * HYSTERESIS_FACTOR):
                old_parent = current.parent
                current.cost = cost_via_neighbor
                current.parent = neighbor_id

                needs_switch = current.is_active and (old_parent is not None)
                return RouteUpdateResult(True, needs_switch, old_parent, neighbor_id)

            return RouteUpdateResult(False, False, None, None)

    def add_child_to_stream(self, flow_id: str, child_id: str) -> Tuple[bool, Optional[str]]:
        with self.lock:
            entry = self.routes.get(flow_id)
            if not entry:
                return False, None

            entry.children.add(child_id)

            if entry.parent is None:
                return False, None

            if not entry.is_active:
                entry.is_active = True
                return True, entry.parent

            return False, entry.parent

    def remove_child_from_stream(self, flow_id: str, child_id: str) -> Tuple[bool, Optional[str]]:
        with self.lock:
            entry = self.routes.get(flow_id)
            if not entry:
                return False, None

            entry.children.discard(child_id)

            if len(entry.children) > 0:
                return False, None

            if entry.parent is not None and entry.is_active:
                entry.is_active = False
                return True, entry.parent

            return False, None

    def remove_neighbor(self, neighbor_id: str) -> Tuple[Dict[str, Tuple[bool, Optional[str]]], list]:
        """
        Remove vizinho caído. Devolve:
        - prune_actions: podas a propagar a montante
        - backup_targets: lista de contactos de avô a ativar se o único pai caiu
        """
        prune_actions = {}
        backup_targets = []

        with self.lock:
            for fid, entry in list(self.routes.items()):
                entry.candidates.pop(neighbor_id, None)

                if neighbor_id in entry.children:
                    entry.children.discard(neighbor_id)
                    if len(entry.children) == 0 and entry.parent is not None and entry.is_active:
                        entry.is_active = False
                        prune_actions[fid] = (True, entry.parent)

                if entry.parent == neighbor_id:
                    if entry.candidates:
                        best_nb, best_cost = min(entry.candidates.items(), key=lambda x: x[1])
                        entry.parent = best_nb
                        entry.cost = best_cost
                    else:
                        entry.cost = float("inf")
                        entry.parent = None
                        if entry.grandparent and entry.grandparent.get("id") != neighbor_id:
                            backup_targets.append((fid, entry.grandparent))

        return prune_actions, backup_targets

    def get_exportable_routes(self, target_peer_id: Optional[str] = None) -> Dict[str, Optional[float]]:
        """Exporta rotas aplicando Split Horizon para o destinatário."""
        with self.lock:
            exported = {}
            for fid, entry in self.routes.items():
                if target_peer_id is not None and entry.parent == target_peer_id:
                    exported[fid] = None  # Split Horizon
                elif entry.cost < float("inf"):
                    exported[fid] = round(entry.cost, 2)
                else:
                    exported[fid] = None
            return exported
import json
import logging
import os
import random
import sys
import time
import traceback

from . import config, rpc
from .log import Log

logger = logging.getLogger(__name__)
logger.propagate = False


class Node(object):
    def __init__(self, meta: dict):
        self.role = 'follower'

        self.group_id = meta['group_id']
        self.id = meta['id']
        self.addr = tuple(meta['addr'])
        self.peers = {k: tuple(v) for k, v in meta['peers'].items()}

        self.conf = config.load_conf()
        self.path = self.conf.NODE_PATH
        os.makedirs(self.path, exist_ok=True)

        # persistent state
        self.current_term = 0
        self.voted_for = None
        self.commit_index = -1
        self.persistent_filename = os.path.join(
            self.path, f"{self.group_id}_{self.id}_persistent.json"
        )
        self.load()

        # log
        logname = os.path.join(self.path, f"{self.group_id}_{self.id}_log.json")
        self.log = Log(logname)

        # volatile state
        self.last_applied = -1
        self.state = {}  # shared JSON object

        # replay committed entries into state
        for i in range(self.commit_index + 1):
            if i <= self.log.last_log_index:
                self._apply_to_state(self.log.entries[i])
                self.last_applied = i

        # leader volatile
        self.next_index = {_id: self.log.last_log_index + 1 for _id in self.peers}
        self.match_index = {_id: -1 for _id in self.peers}

        self.leader_id = None
        self.vote_ids = {_id: False for _id in self.peers}
        self.client_addr = None

        # tick
        self.election_timeout = (2.0, 4.0)
        self.heartbeat_interval = 0.5
        self.next_leader_election_time = time.time() + random.uniform(*self.election_timeout)
        self.next_heartbeat_time = 0

        # rpc
        self.rpc_endpoint = rpc.Endpoint(self.addr, timeout=0.3)

        # per-node logger file
        log_filename = os.path.join(self.path, f"{self.group_id}_{self.id}.log")
        handler = logging.FileHandler(log_filename, 'a')
        handler.setFormatter(logging.Formatter(
            '%(asctime)s %(levelname)s %(funcName)s [line:%(lineno)d] %(message)s'
        ))
        logger.addHandler(handler)

    # ------------------------------------------------------------ persistence
    def load(self):
        if not os.path.exists(self.persistent_filename):
            self.save()
            return
        with open(self.persistent_filename, 'r') as f:
            data = json.load(f)
        self.current_term = data['current_term']
        self.voted_for = data['voted_for']
        self.commit_index = data.get('commit_index', -1)

    def save(self):
        with open(self.persistent_filename, 'w') as f:
            json.dump({
                'current_term': self.current_term,
                'voted_for': self.voted_for,
                'commit_index': self.commit_index,
            }, f, indent=4)

    # ------------------------------------------------------------ state machine
    def _apply_to_state(self, entry: dict):
        op = entry.get('op')
        if op == 'set':
            self.state[entry['key']] = entry.get('value')
        elif op == 'del':
            self.state.pop(entry.get('key'), None)
        elif op == 'replace':
            v = entry.get('value')
            self.state = dict(v) if isinstance(v, dict) else {}
        # 'noop' or unknown: ignore

    def _apply_committed(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            if self.last_applied <= self.log.last_log_index:
                self._apply_to_state(self.log.entries[self.last_applied])
                logger.info(f"applied entry {self.last_applied}: state={self.state}")

    # ------------------------------------------------------------ routing
    def redirect(self, data: dict, addr) -> dict:
        if not data:
            return {}

        if data.get('type') in ('client_append_entries', 'client_read'):
            if self.role != 'leader':
                if self.leader_id and self.leader_id in self.peers:
                    logger.info(f"redirect {data['type']} -> leader {self.leader_id}")
                    self.rpc_endpoint.send(data, self.peers[self.leader_id])
                return {}
            self.client_addr = (addr[0], self.conf.CLIENT_PORT)
            return data

        if data.get('dst_id') and data.get('dst_id') != self.id:
            logger.info(f"redirect to: {data.get('dst_id')}")
            self.rpc_endpoint.send(data, self.peers.get(data.get('dst_id')))
            return {}

        return data

    # ------------------------------------------------------------ raft rpcs
    def append_entries(self, data: dict) -> bool:
        src = data.get('src_id')
        response = {
            'type': 'append_entries_response',
            'src_id': self.id,
            'dst_id': src,
            'term': self.current_term,
            'success': False,
        }

        if data.get('term') < self.current_term:
            self.rpc_endpoint.send(response, self.peers.get(src))
            return False

        prev_log_index = data.get('prev_log_index', -1)
        prev_log_term = data.get('prev_log_term')

        if prev_log_term != self.log.get_log_term(prev_log_index):
            self.log.delete_entries(prev_log_index)
            response['success'] = False
        else:
            entries = data.get('entries', [])
            if entries:
                self.log.append_entries(prev_log_index, entries)
            response['success'] = True

        response['match_index'] = self.log.last_log_index
        self.rpc_endpoint.send(response, self.peers.get(src))

        leader_commit = data.get('leader_commit', -1)
        if leader_commit > self.commit_index:
            self.commit_index = min(leader_commit, self.log.last_log_index)
            self._apply_committed()
            self.save()

        self.leader_id = data.get('leader_id')
        return True

    def request_vote(self, data: dict) -> bool:
        src = data.get('src_id')
        response = {
            'type': 'request_vote_response',
            'src_id': self.id,
            'dst_id': src,
            'term': self.current_term,
            'vote_granted': False,
        }

        if data.get('term') < self.current_term:
            self.rpc_endpoint.send(response, self.peers.get(src))
            return False

        last_log_index = data.get('last_log_index', -1)
        last_log_term = data.get('last_log_term', -1)
        up_to_date = (
            last_log_term > self.log.last_log_term
            or (last_log_term == self.log.last_log_term and last_log_index >= self.log.last_log_index)
        )

        candidate_id = data.get('candidate_id')
        if self.voted_for in (None, candidate_id) and up_to_date:
            self.voted_for = candidate_id
            self.save()
            response['vote_granted'] = True

        self.rpc_endpoint.send(response, self.peers.get(src))
        return response['vote_granted']

    # ------------------------------------------------------------ role behaviors
    def all_do(self, data: dict):
        self._apply_committed()

        if data.get('term', -1) > self.current_term:
            logger.info(f"become follower (term {data['term']} > {self.current_term})")
            self.next_leader_election_time = time.time() + random.uniform(*self.election_timeout)
            self.role = 'follower'
            self.current_term = data['term']
            self.voted_for = None
            self.save()
            self.leader_id = None

    def follower_do(self, data: dict) -> bool:
        reset = False
        t = data.get('type')

        if t == 'append_entries':
            reset = self.append_entries(data)
        elif t == 'request_vote':
            reset = self.request_vote(data)

        if reset:
            self.next_leader_election_time = time.time() + random.uniform(*self.election_timeout)

        if time.time() > self.next_leader_election_time:
            logger.info('follower -> candidate (election timeout)')
            self.role = 'candidate'
            self.current_term += 1
            self.voted_for = self.id
            self.save()
            self.leader_id = None
            self.vote_ids = {_id: False for _id in self.peers}
            self.next_leader_election_time = time.time() + random.uniform(*self.election_timeout)
            return True
        return False

    def candidate_do(self, data: dict) -> bool:
        for dst_id in self.peers:
            request = {
                'type': 'request_vote',
                'src_id': self.id,
                'dst_id': dst_id,
                'term': self.current_term,
                'candidate_id': self.id,
                'last_log_index': self.log.last_log_index,
                'last_log_term': self.log.last_log_term,
            }
            self.rpc_endpoint.send(request, self.peers.get(dst_id))

        if data.get('type') == 'request_vote_response':
            self.vote_ids[data.get('src_id')] = data.get('vote_granted', False)
            vote_count = sum(1 for v in self.vote_ids.values() if v)
            # majority of total (peers + self); self always votes for self
            if vote_count + 1 >= (len(self.peers) + 1) // 2 + 1:
                logger.info(f'become leader (peer_votes={vote_count}, peers={len(self.peers)})')
                self.role = 'leader'
                self.leader_id = self.id
                self.next_heartbeat_time = 0
                self.next_index = {_id: self.log.last_log_index + 1 for _id in self.peers}
                self.match_index = {_id: -1 for _id in self.peers}
                # no-op so prior-term entries can be committed (Raft §5.4.2)
                self.log.append_entries(
                    self.log.last_log_index,
                    [{'op': 'noop', 'term': self.current_term}],
                )
                return True

        if data.get('type') == 'append_entries':
            logger.info('candidate -> follower (saw leader)')
            self.next_leader_election_time = time.time() + random.uniform(*self.election_timeout)
            self.role = 'follower'
            self.voted_for = None
            self.save()
            return False

        if time.time() > self.next_leader_election_time:
            logger.info('candidate election timeout, restart')
            self.next_leader_election_time = time.time() + random.uniform(*self.election_timeout)
            self.current_term += 1
            self.voted_for = self.id
            self.save()
            self.vote_ids = {_id: False for _id in self.peers}
            return False

        return False

    def leader_do(self, data: dict):
        # rule 1: heartbeats / replication
        if time.time() > self.next_heartbeat_time:
            self.next_heartbeat_time = time.time() + self.heartbeat_interval
            for dst_id in self.peers:
                ni = self.next_index[dst_id]
                request = {
                    'type': 'append_entries',
                    'src_id': self.id,
                    'dst_id': dst_id,
                    'term': self.current_term,
                    'leader_id': self.id,
                    'prev_log_index': ni - 1,
                    'prev_log_term': self.log.get_log_term(ni - 1),
                    'entries': self.log.get_entries(ni),
                    'leader_commit': self.commit_index,
                }
                self.rpc_endpoint.send(request, self.peers.get(dst_id))

        # rule 2: client write
        if data.get('type') == 'client_append_entries':
            entry = {k: v for k, v in data.items() if k != 'type'}
            entry['term'] = self.current_term
            self.log.append_entries(self.log.last_log_index, [entry])
            logger.info(f'leader appended: {entry}')

        # client read
        if data.get('type') == 'client_read':
            key = data.get('key')
            response = {
                'type': 'read_response',
                'key': key,
                'value': self.state.get(key) if key else None,
                'state': dict(self.state),
                'leader': self.id,
                'term': self.current_term,
            }
            if self.client_addr:
                self.rpc_endpoint.send(response, self.client_addr)
            return

        # rule 3: process append_entries_response
        if data.get('type') == 'append_entries_response':
            src = data.get('src_id')
            if data.get('success'):
                mi = data.get('match_index', self.match_index.get(src, -1))
                self.match_index[src] = max(self.match_index.get(src, -1), mi)
                self.next_index[src] = self.match_index[src] + 1
            else:
                self.next_index[src] = max(0, self.next_index.get(src, 0) - 1)

        # rule 4: advance commit_index
        total = len(self.peers) + 1
        majority = total // 2 + 1
        new_commit = self.commit_index
        for n in range(self.log.last_log_index, self.commit_index, -1):
            if self.log.get_log_term(n) != self.current_term:
                continue
            count = 1  # leader
            for _id in self.match_index:
                if self.match_index[_id] >= n:
                    count += 1
            if count >= majority:
                new_commit = n
                break

        if new_commit > self.commit_index:
            self.commit_index = new_commit
            self.save()
            self._apply_committed()
            logger.info(f'commit_index={self.commit_index}, state={self.state}')
            if self.client_addr:
                response = {
                    'type': 'commit_response',
                    'index': self.commit_index,
                    'state': dict(self.state),
                }
                self.rpc_endpoint.send(response, self.client_addr)

    # ------------------------------------------------------------ main loop
    def run(self):
        while True:
            try:
                try:
                    data, addr = self.rpc_endpoint.recv()
                except Exception:
                    data, addr = {}, None

                if data is None:
                    data = {}

                data = self.redirect(data, addr)
                self.all_do(data)

                if self.role == 'follower':
                    if self.follower_do(data):
                        continue
                if self.role == 'candidate':
                    if self.candidate_do(data):
                        continue
                if self.role == 'leader':
                    self.leader_do(data)

            except KeyboardInterrupt:
                self.rpc_endpoint.close()
                sys.exit(0)
            except Exception:
                traceback.print_exc()
                logger.info(traceback.format_exc())


def main() -> int:
    meta = {
        "group_id": "demo",
        "id": "0",
        "addr": ("localhost", 10000),
        "peers": {
            "1": ("localhost", 10001),
            "2": ("localhost", 10002),
            "3": ("localhost", 10003),
            "4": ("localhost", 10004),
        },
    }
    Node(meta).run()
    return 0


if __name__ == "__main__":
    sys.exit(main())

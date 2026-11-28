# Deploying storyapp on the K3s cluster

Runbook for putting the storytelling app onto the group's 3-VM K3s cluster, then collecting
evidence for tests T1–T10 from the Cloud Implementation handbook.

> Run every `kubectl` command on a K3s server VM as `sudo k3s kubectl ...`, or set up
> `kubectl` with the cluster's kubeconfig. **Never paste the K3s token, DB password or
> OpenAI key into chats, documents or screenshots.**

---

## 0. Before you start

Each check below has to pass before anything is deployed.

| Check | Command | Expected |
|---|---|---|
| One cluster with 3 nodes (handbook §5, T2) | `sudo k3s kubectl get nodes -o wide` | **3 rows**, all `Ready`, roles `control-plane,etcd` |
| Pod networking across VMs (T3) | see §0.1 | DNS + HTTP work between pods on different nodes |
| VMs can reach the internet via Cloud NAT | `curl -sI https://registry-1.docker.io` on each VM | an HTTP response |
| Bundled Traefik + local-path storage are running | `sudo k3s kubectl -n kube-system get pods` | `traefik-…`, `local-path-provisioner-…` Running |

If `get nodes` shows only one node on each VM, the servers are separate clusters, so fix that
first (handbook §5.1). Nothing below works on separate clusters.

### 0.1 Quick cross-node test (T3)
```bash
sudo k3s kubectl create deployment hello --image=nginx:1.27-alpine --replicas=3
sudo k3s kubectl expose deployment hello --port=80
sudo k3s kubectl get pods -o wide -l app=hello            # should be on different NODEs
sudo k3s kubectl run t --rm -it --image=busybox:1.36 --restart=Never -- wget -qO- http://hello
sudo k3s kubectl delete deployment hello && sudo k3s kubectl delete service hello
```

---

## 1. Build the image and get it onto every node

The image is the same for every component; the command / `ROLE` decides what runs.

### Option A (simplest): build on one VM, import on all three
On **VM 1** (copy the repo there first, e.g. `gcloud compute scp --recurse --tunnel-through-iap storyapp k3s-server-1:~ --zone ZONE`):
```bash
sudo apt-get update && sudo apt-get install -y docker.io
cd ~/storyapp
sudo docker build -t storyapp:1.0 .
sudo docker save storyapp:1.0 -o storyapp-1.0.tar
sudo k3s ctr images import storyapp-1.0.tar        # this node
```
Copy `storyapp-1.0.tar` to VM 2 and VM 3 and run `sudo k3s ctr images import storyapp-1.0.tar`
on each. Check with `sudo k3s crictl images | grep storyapp` on all three.
`k8s/kustomization.yaml` already uses `storyapp:1.0`, so nothing to edit.

### Option B: Artifact Registry (any node can pull, better when nodes are added)
```bash
gcloud artifacts repositories create storyapp --repository-format=docker --location=REGION
gcloud builds submit --tag REGION-docker.pkg.dev/PROJECT/storyapp/storyapp:1.0 .
```
Then set `newName: REGION-docker.pkg.dev/PROJECT/storyapp/storyapp` in `k8s/kustomization.yaml`
(and the `image:` in `k8s/tests/test-jobs.yaml`), and create the pull secret `regcred` from a
service-account key with the *Artifact Registry Reader* role:
```bash
sudo k3s kubectl create namespace storyapp
sudo k3s kubectl -n storyapp create secret docker-registry regcred \
  --docker-server=REGION-docker.pkg.dev --docker-username=_json_key \
  --docker-password="$(cat key.json)"
rm key.json        # the key is a credential, don't keep it lying around
```

---

## 2. Secrets and the schema (not stored in git)

```bash
cd ~/storyapp
sudo k3s kubectl apply -f k8s/00-namespace.yaml
sudo k3s kubectl -n storyapp create secret generic storyapp-secrets \
  --from-literal=POSTGRES_PASSWORD="$(openssl rand -hex 16)" \
  --from-literal=OPENAI_API_KEY=""          # leave empty for fake agents
sudo k3s kubectl -n storyapp create configmap story-schema --from-file=schema.sql
```
`story-schema` must exist **before** Postgres starts for the first time (it is only run on an empty database).

---

## 3. Deploy

```bash
sudo k3s kubectl apply -k k8s/
sudo k3s kubectl -n storyapp rollout status statefulset/nats statefulset/postgres
sudo k3s kubectl -n storyapp rollout status deploy/api deploy/orchestrator \
  deploy/agent-plot deploy/agent-character deploy/agent-dialogue deploy/agent-continuity
sudo k3s kubectl -n storyapp get pods -o wide        # evidence: which VM each pod is on
```
Validate without changing anything: `sudo k3s kubectl apply --dry-run=server -k k8s/`.

### 3.1 Check the stateful services
```bash
# NATS: 3 servers in one cluster, streams replicated 3x
sudo k3s kubectl -n storyapp exec nats-0 -- wget -qO- "localhost:8222/routez" | grep -c remote_id   # expect 2
sudo k3s kubectl -n storyapp exec nats-0 -- wget -qO- "localhost:8222/jsz?streams=true"             # replicas: 3, cluster leader
# PostgreSQL: tables exist
sudo k3s kubectl -n storyapp exec postgres-0 -- psql -U story -d story -c '\dt'
```
(Streams appear after the app's first connection: the API/orchestrator/agents create them.)

---

## 4. Smoke test

```bash
sudo k3s kubectl apply -f k8s/tests/test-jobs.yaml
sudo k3s kubectl -n storyapp logs -f job/test-concurrent      # expect two PASS lines
```
Through Traefik from a VM: `curl -s http://localhost/health` → `{"ok":true}`.
From your laptop, use `sudo k3s kubectl -n storyapp port-forward svc/api 8000:8000` on a VM plus an
IAP SSH tunnel, or open the docs at `/docs`. A public HTTPS load balancer is not part of this
deployment (handbook §6.4).

---

## 5. Autoscaling with KEDA (T7)

```bash
sudo k3s kubectl apply --server-side -f https://github.com/kedacore/keda/releases/download/v2.16.0/keda-2.16.0.yaml
sudo k3s kubectl -n keda rollout status deploy/keda-operator
sudo k3s kubectl apply -f k8s/40-keda.yaml
sudo k3s kubectl -n storyapp get scaledobjects,hpa
```
Watch it scale during a load test: `sudo k3s kubectl -n storyapp get deploy -w`.

## 6. NetworkPolicies (optional, apply last)
Check the CIDR in `k8s/50-networkpolicy.yaml` matches your subnet, then:
```bash
sudo k3s kubectl apply -f k8s/50-networkpolicy.yaml
sudo k3s kubectl -n storyapp get pods            # all must stay Ready
# allowed:   API -> Postgres
sudo k3s kubectl -n storyapp exec deploy/api -- python -c "import socket;socket.create_connection(('story-db-rw',5432),3);print('allowed')"
# forbidden: agent -> Postgres (expect a timeout)
sudo k3s kubectl -n storyapp exec deploy/agent-plot -- python -c "import socket;socket.create_connection(('story-db-rw',5432),3);print('allowed')"
```

---

## 7. Test plan and evidence (handbook §10–11)

Record **real** outputs only. Fill in the table at the end as you go.

| Test | How | Evidence to keep |
|---|---|---|
| **T1** VM connectivity | `gcloud compute instances list`, firewall rules list, `nc -vz <peer> 6443` | outputs |
| **T2** one cluster | `kubectl get nodes -o wide` | 3 Ready server nodes |
| **T3** cross-node pods | §0.1 | pod placement + successful wget |
| **T4** broker reliability | start the loadtest job, then `kubectl -n storyapp delete pod <an agent-plot pod>` while it runs | job still 0 failures; agent logs show `delivery=2` for the lost task (`kubectl logs -l app=agent-plot`) |
| **T5** shared-state race | `test-concurrent` job | `PASS: no lost updates`, `PASS: duplicate request committed once` |
| **T6** single-node failure | with a restore plan: `kubectl drain <node> --ignore-daemonsets --delete-emptydir-data` (gentle) or stop one VM | `get nodes`, pods rescheduled, NATS still 2/3, time until loadtest succeeds again. Note: Postgres on that node = writes unavailable until it returns |
| **T7** horizontal scaling | set `FAKE_DELAY: "1"` in `01-config.yaml`, re-apply, restart pods; delete the ScaledObjects for a manual comparison; for N in 1,2,3: `kubectl scale deploy agent-plot agent-character agent-dialogue agent-continuity --replicas=N`, run the loadtest job with `--label "CLUSTER N replicas"` | the job log summary per N |
| **T8** multi-user load | loadtest job with `--users 5/10/20` | throughput, p50/p95, error rate |
| **T9** DB failover | **not implemented** (single Postgres); say so | — |
| **T10** monitoring | `kubectl top nodes/pods` (K3s ships metrics-server), `kubectl get events` | outputs |

To re-run the loadtest job with different arguments:
```bash
sudo k3s kubectl -n storyapp delete job loadtest
# edit args in k8s/tests/test-jobs.yaml (keep only the loadtest Job, or delete test-concurrent too)
sudo k3s kubectl apply -f k8s/tests/test-jobs.yaml
sudo k3s kubectl -n storyapp logs -f job/loadtest
```

Per-request stage timings are also stored in the database:
```bash
sudo k3s kubectl -n storyapp exec postgres-0 -- psql -U story -d story -c \
 "SELECT version, agents, timings FROM story_events ORDER BY id DESC LIMIT 5"
```

### Evidence table (fill in from real runs)
| Scenario | Date | K3s version | VM type | Replicas/role | FAKE_DELAY | Requests | Completed | Failed | Window (s) | Throughput (req/s) | p50 (s) | p95 (s) | Notes |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| | | | | | | | | | | | | | |

Local (single laptop, not cluster) results are in `results-local.csv`; keep them separate from cluster results.

---

## 8. Updating the app
```bash
sudo docker build -t storyapp:1.1 . && sudo docker save storyapp:1.1 -o storyapp-1.1.tar
# import on all 3 nodes, set newTag: "1.1" in k8s/kustomization.yaml, then
sudo k3s kubectl apply -k k8s/
```
If you change `schema.sql` after the first deploy, apply the change with `psql` (the init script only runs on an empty database).

## 9. Known limitations (be honest about these in evaluation)
- **PostgreSQL is a single instance** on node-local storage: no automatic failover (T9 not possible). If its VM fails, story writes stop until it returns (consistency is kept, availability is lost). Upgrade path: Patroni or CloudNativePG behind the same `story-db-rw` name.
- **local-path volumes are tied to one VM**: NATS keeps working with 2 of 3 nodes, but the lost node's copy only returns with that VM.
- **Timings come from different pods**, so clock differences between VMs add small errors to the stage breakdown.
- **No public HTTPS load balancer** is configured; access is via Traefik on the VMs (internal) or port-forward/IAP.
- **Scaling agents does not scale** Postgres, the orchestrator or OpenAI rate limits.

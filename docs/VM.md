# Running NightShift on a cloud VM

Live mode needs more memory than most laptops have: the demo alone asks for about 6 GB, and each env is a
separate k3d cluster.

## 1. Create the VM (in your own cloud account)

| | Staging only (week 1) | Staging + prod-sim (week 5+) |
|---|---|---|
| vCPU / RAM | 4 vCPU / 16 GB | 8 vCPU / 32 GB |
| Disk | 60 GB SSD | 100 GB SSD |
| OS | Ubuntu 24.04 LTS, x86_64 | same |

Any provider works. Comparable shapes include GCP `e2-standard-4` / `e2-standard-8`, AWS `m7i.xlarge` /
`m7i.2xlarge`, Azure `D4s_v5` / `D8s_v5`, or a 16/32 GB dedicated-vCPU droplet or cloud server elsewhere.
Check the current hourly price on the provider's page before you create it, and look at student credit
programs (e.g. the GitHub Student Developer Pack partners, Azure for Students, Google Cloud education credits).

Settings:

- **Authentication:** SSH key only. Paste your public key (`~/.ssh/id_ed25519.pub` on your laptop).
- **Firewall:** allow inbound **TCP 22 only**. Nothing else is exposed; all UIs are reached through an SSH tunnel.
- **Stop or delete it when you're not using it.** A running VM bills by the hour.

### Recommended: Google Cloud free trial (checked December 2026)

New accounts get **$300 of credit for 90 days** and are not billed during the trial
([terms](https://docs.cloud.google.com/free)). That covers this whole project several times over.

1. Sign up at cloud.google.com/free and create a project (e.g. `nightshift`). Enable the Compute Engine API.
2. **Compute Engine → VM instances → Create instance**
   - Name `nightshift-vm`, region **asia-south1 (Mumbai)** (closest to Bangalore), any zone
   - Machine: **E2 → e2-standard-4** (4 vCPU, 16 GB) for week 1. Switch to e2-standard-8 (32 GB) from week 5
     (stop the VM → Edit → machine type).
   - Boot disk: **Ubuntu 24.04 LTS (x86/64)**, **Balanced persistent disk, 60 GB**
   - Firewall: leave HTTP/HTTPS **unticked**. The default network already allows SSH (port 22).
   - Security → Manage access → **Add manually generated SSH keys**: paste one line,
     `aashitha:ssh-ed25519 AAAA… ` (the contents of `~/.ssh/id_ed25519.pub`, with `aashitha:` in front;
     that prefix becomes your SSH user name).
3. Note the **External IP** on the instances list. SSH user = `aashitha`.
4. When you are done for the day: **Stop** the instance. (A stopped VM only bills for its disk.)

The console shows a monthly estimate for the machine before you click Create; that is the price to check.

## 2. Copy the repo and bootstrap (from your laptop, PowerShell)

```powershell
$VM = "ubuntu@<VM-IP>"          # user name depends on the image: ubuntu (AWS/GCP), azureuser (Azure), root (others)
tar -czf nightshift.tgz --exclude=.venv --exclude=runs -C .. nightshift
scp nightshift.tgz "${VM}:~/"
ssh $VM "tar -xzf nightshift.tgz && sudo bash nightshift/infra/scripts/bootstrap-vm.sh"
```

## 3. Run the week-1 acceptance test (about 45-75 minutes, survives SSH drops)

```powershell
ssh $VM "cd nightshift && mkdir -p runs && tmux new -d -s week1 'bash infra/scripts/run-week1.sh staging 2>&1 | tee runs/week1.log'"
ssh $VM "tail -n 30 nightshift/runs/week1.log"     # check progress any time
```

## 4. Watch it in Grafana and Jaeger (SSH tunnel)

```powershell
ssh -N -L 18080:127.0.0.1:18080 $VM
```

Then open http://127.0.0.1:18080/grafana and http://127.0.0.1:18080/jaeger/ui on your laptop. The tunnel only
works while `run-week1.sh` (or `infra/scripts/port-forward.sh staging`) is running on the VM.

## 5. Bring results back and stop paying

```powershell
scp -r "${VM}:~/nightshift/runs/week1-staging" .\runs\
```

Then stop (or delete) the VM in your provider's console.

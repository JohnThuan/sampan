# Adding the GPU laptop

The laptop is behind NAT, so the VMs can't reach it directly. Tailscale (WireGuard underneath) puts all of them on one private network. None of this has been tested yet.

1. **In WSL2, install Docker Engine inside the distro**, not Docker Desktop. Docker Desktop runs containers in a separate VM, so it may not be able to publish ports on the Tailscale address.
2. **Install the NVIDIA Container Toolkit** in WSL2. The Windows driver already covers the GPU, so don't install a Linux one. Then:
   ```
   sudo nvidia-ctk runtime configure --runtime=docker
   sudo systemctl restart docker
   docker run --rm --gpus all ubuntu nvidia-smi
   ```
   Don't go on until that prints the 4070.
3. **Install Tailscale** in WSL2 and on `sampan-1`, and run `sudo tailscale up` on both. Check that they can `tailscale ping` each other.
4. **Start the agent** in WSL2, with the token from `deploy/token`:
   ```
   export SAMPAN_TOKEN=...
   bin/agent -node laptop -ip $(tailscale ip -4) -server http://<sampan-1 tailscale IP>:7070
   ```
   The first log line should say `gpu 1`.
5. **Run Glare:**
   ```
   bin/sampan run glare --image <image> --gpu 1 --port <port>
   ```

The laptop goes offline when it sleeps, and Glare goes with it, since no other node has a GPU. Its task waits as "no node has room" until the laptop is back.

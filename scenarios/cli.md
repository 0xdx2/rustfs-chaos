brew install kind kubectl helm
> brew install --cask docker 
kind create cluster --config scenarios/kind-cluster.yaml
kubectl get nodes


kubectl create namespace chaos-mesh

helm install chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-mesh \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/containerd/containerd.sock

helm upgrade chaos-mesh chaos-mesh/chaos-mesh \
  --namespace chaos-mesh \
  --set chaosDaemon.runtime=containerd \
  --set chaosDaemon.socketPath=/run/containerd/containerd.sock

kubectl get pods --namespace chaos-mesh

> kubectl create -f scenarios/local-rustfs.yml
> kubectl delete -f scenarios/local-rustfs.yml
> kubectl delete namespace rustfs

helm repo add rustfs https://charts.rustfs.com
helm install rustfs rustfs/rustfs -n rustfs --create-namespace

> helm list -n rustfs
> helm uninstall rustfs
> kubectl get svc -n rustfs

kubectl get pods -w -l app.kubernetes.io/name=rustfs -n rustfs

kubectl port-forward svc/rustfs-svc 9000:9000 -n rustfs &
kubectl port-forward svc/rustfs-svc 9001:9001 -n rustfs &


cargo run -- --config scenarios/deterministic/osd-podkill.yaml --output-dir ./reports run


> lsof -i :9000
> docker ps -a
> docker stop $(container_id)
> 

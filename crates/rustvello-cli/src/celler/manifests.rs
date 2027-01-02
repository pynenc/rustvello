//! What Kubernetes needs to run the keepers of one store, as YAML.

use std::io::Write;

use clap::Args;

use super::{Out, Outcome};

const PORT: u16 = 7717;
const METRICS: u16 = 9717;

#[derive(Args)]
pub(crate) struct Manifests {
    /// Name of the app; the parts are called `<name>-celler`
    #[arg(long, value_parser = label)]
    name: String,

    /// Where the keepers run
    #[arg(long, value_parser = label)]
    namespace: String,

    /// An image with the program `rustvello`
    #[arg(long, value_parser = word)]
    image: String,

    /// How many keepers, each on a machine of its own
    #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u8).range(1..=3))]
    keepers: u8,

    /// Size of the disk of each keeper
    #[arg(long, default_value = "10Gi", value_parser = word)]
    storage: String,

    /// Kind of disk; without it the usual one of the cluster
    #[arg(long, value_parser = word)]
    storage_class: Option<String>,

    /// Also use control machines. Their store, etcd, shares the disk with a keeper
    /// there and can become too slow
    #[arg(long)]
    allow_control_plane: bool,

    /// Let only the pods of the namespace reach the keepers
    #[arg(long)]
    network_policy: bool,
}

/// A name that every part of Kubernetes takes, with room for what is added.
fn label(text: &str) -> Result<String, String> {
    let is_fine = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-';
    let begins = text
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_lowercase());
    if begins && text.len() <= 40 && !text.ends_with('-') && text.bytes().all(is_fine) {
        return Ok(text.to_owned());
    }
    Err("small letters, digits and `-`, a letter first, at most 40".to_owned())
}

/// Something that stands in quotes in the output.
fn word(text: &str) -> Result<String, String> {
    let is_fine = |byte: u8| byte.is_ascii_graphic() && !b"\"\\".contains(&byte);
    if !text.is_empty() && text.bytes().all(is_fine) {
        return Ok(text.to_owned());
    }
    Err("one word without quotes".to_owned())
}

pub(super) fn run(asked: &Manifests) -> Outcome {
    let mut out = Out::new();
    out.write_all(asked.yaml().as_bytes())?;
    out.flush()?;
    Ok(0)
}

/// Every line further to the right.
fn indented(text: &str, by: usize) -> String {
    let space = " ".repeat(by);
    text.lines()
        .map(|line| match line {
            "" => "\n".to_owned(),
            line => format!("{space}{line}\n"),
        })
        .collect()
}

impl Manifests {
    fn yaml(&self) -> String {
        let mut parts = vec![
            self.config(),
            self.referee(),
            self.service(),
            self.stateful_set(),
            self.budget(),
        ];
        if self.network_policy {
            parts.push(self.policy());
        }
        format!("{}{}", self.header(), parts.join("---\n"))
    }

    fn header(&self) -> String {
        let Self {
            name, namespace, ..
        } = self;
        format!(
            "\
# The keepers of a Celler store. Celler is new and not yet used in production.
#
# 1. The secret that keepers and workers have to know is not in this file. Make it once:
#
#      kubectl create secret generic {name}-celler-secret --namespace {namespace} \\
#        --from-literal=secret=\"$(openssl rand -hex 32)\"
#
# 2. Apply this file.
#
# 3. Workers use ONE address, whichever keeper writes at the moment:
#
#      celler://{name}-celler:{PORT}                 in the namespace {namespace}
#      celler://{name}-celler.{namespace}.svc:{PORT}    from other namespaces
#
#    and the same secret, for example as an environment variable from the Secret above.
#
# Never put the keepers under an autoscaler: only workers scale.
---
"
        )
    }

    fn meta(&self, more: &str) -> String {
        let Self {
            name, namespace, ..
        } = self;
        format!(
            "\
metadata:
  name: {name}-celler{more}
  namespace: {namespace}
  labels:
    app.kubernetes.io/name: celler
    app.kubernetes.io/instance: {name}
"
        )
    }

    /// The settings of a keeper, without its address.
    fn toml(&self) -> String {
        let Self {
            name, namespace, ..
        } = self;
        let floor = self.keepers.min(2);
        format!(
            "\
folder = \"/var/lib/celler/store\"
listen = \"0.0.0.0:{PORT}\"
metrics_listen = \"0.0.0.0:{METRICS}\"
secret_file = \"/run/secrets/celler/secret\"
referee = \"kubernetes:{namespace}/{name}-celler\"
floor = {floor}

[store]
# These two, the refuge counted twice (its journal lies in shared memory), take
# half of the memory limit of the container. The rest is for texts, calls at work,
# copies and the program. A keeper never uses more than its share of the limit:
# raise `memory_bytes` and the limit together.
memory_bytes = 1073741824
refuge_bytes = 268435456
# Here work goes on while the disk is slow or away.
refuge_folder = \"/var/lib/celler-refuge\"
"
        )
    }

    fn config(&self) -> String {
        format!(
            "\
# The settings of the keepers. After a change: kubectl rollout restart.
apiVersion: v1
kind: ConfigMap
{}data:
  keeper.toml: |
{}",
            self.meta("-settings"),
            indented(&self.toml(), 4)
        )
    }

    fn referee(&self) -> String {
        let name = &self.name;
        let namespace = &self.namespace;
        let meta = self.meta("");
        format!(
            "\
# The referee: the keepers write here who of them decides. It begins empty. Never
# change or delete it while the store is in use.
apiVersion: v1
kind: ConfigMap
{meta}---
apiVersion: v1
kind: ServiceAccount
{meta}---
# The keepers may read and change this one ConfigMap, and nothing else.
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
{meta}rules:
  - apiGroups: [\"\"]
    resources: [configmaps]
    resourceNames: [{name}-celler]
    verbs: [get, update]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
{meta}roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {name}-celler
subjects:
  - kind: ServiceAccount
    name: {name}-celler
    namespace: {namespace}
"
        )
    }

    fn selector(&self, by: usize) -> String {
        let labels = format!(
            "app.kubernetes.io/name: celler\napp.kubernetes.io/instance: {}\n",
            self.name
        );
        indented(&labels, by)
    }

    fn service(&self) -> String {
        format!(
            "\
# One name for all keepers. They have to find each other before they are ready.
apiVersion: v1
kind: Service
{}spec:
  clusterIP: None
  publishNotReadyAddresses: true
  selector:
{}  ports:
    - name: celler
      port: {PORT}
      targetPort: celler
    - name: metrics
      port: {METRICS}
      targetPort: metrics
",
            self.meta(""),
            self.selector(4)
        )
    }

    fn affinity(&self) -> String {
        let nodes = if self.allow_control_plane {
            ""
        } else {
            "  \
  # Not beside etcd, the store of Kubernetes: both bring every change to the disk at once.
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
        - matchExpressions:
            - key: node-role.kubernetes.io/control-plane
              operator: DoesNotExist
            - key: node-role.kubernetes.io/etcd
              operator: DoesNotExist
"
        };
        format!(
            "\
affinity:
{nodes}  # Two keepers on one machine would be lost together.
  podAntiAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      - topologyKey: kubernetes.io/hostname
        labelSelector:
          matchLabels:
{}",
            self.selector(12)
        )
    }

    fn stateful_set(&self) -> String {
        let Self {
            name,
            namespace,
            image,
            keepers,
            storage,
            ..
        } = self;
        let class = self
            .storage_class
            .as_ref()
            .map(|class| format!("        storageClassName: \"{class}\"\n"))
            .unwrap_or_default();
        format!(
            "\
apiVersion: apps/v1
kind: StatefulSet
{meta}spec:
  serviceName: {name}-celler
  replicas: {keepers}
  # All at once: a keeper that starts can need the others.
  podManagementPolicy: Parallel
  selector:
    matchLabels:
{selector}  template:
    metadata:
      labels:
{labels}    spec:
      serviceAccountName: {name}-celler
      # Time to finish what was begun and to hand over.
      terminationGracePeriodSeconds: 60
{affinity}      securityContext:
        runAsNonRoot: true
        runAsUser: 10001
        runAsGroup: 10001
        fsGroup: 10001
        fsGroupChangePolicy: OnRootMismatch
        seccompProfile:
          type: RuntimeDefault
      containers:
        - name: keeper
          image: \"{image}\"
          command: [rustvello, celler, serve]
          args:
            - --config=/etc/celler/keeper.toml
            - --address=$(POD_NAME).{name}-celler.{namespace}.svc:{PORT}
          env:
            - name: POD_NAME
              valueFrom:
                fieldRef:
                  fieldPath: metadata.name
          ports:
            - name: celler
              containerPort: {PORT}
            - name: metrics
              containerPort: {METRICS}
          livenessProbe:
            httpGet:
              path: /livez
              port: metrics
            periodSeconds: 10
            timeoutSeconds: 3
            failureThreshold: 3
          readinessProbe:
            httpGet:
              path: /readyz
              port: metrics
            periodSeconds: 5
            timeoutSeconds: 3
          resources:
            requests:
              cpu: 250m
              memory: 1Gi
            limits:
              memory: 3Gi
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: [ALL]
          volumeMounts:
            - name: data
              mountPath: /var/lib/celler
            - name: refuge
              mountPath: /var/lib/celler-refuge
            - name: settings
              mountPath: /etc/celler
              readOnly: true
            - name: secret
              mountPath: /run/secrets/celler
              readOnly: true
      volumes:
        # In memory; it counts for the memory limit of the container.
        - name: refuge
          emptyDir:
            medium: Memory
            sizeLimit: 320Mi
        - name: settings
          configMap:
            name: {name}-celler-settings
        - name: secret
          secret:
            secretName: {name}-celler-secret
            defaultMode: 0440
  volumeClaimTemplates:
    - metadata:
        name: data
      spec:
        accessModes: [ReadWriteOnce]
{class}        resources:
          requests:
            storage: \"{storage}\"
",
            meta = self.meta(""),
            selector = self.selector(6),
            labels = self.selector(8),
            affinity = indented(&self.affinity(), 6),
        )
    }

    fn budget(&self) -> String {
        format!(
            "\
# Work on the machines takes one keeper at a time.
apiVersion: policy/v1
kind: PodDisruptionBudget
{}spec:
  maxUnavailable: 1
  selector:
    matchLabels:
{}",
            self.meta(""),
            self.selector(6)
        )
    }

    fn policy(&self) -> String {
        format!(
            "\
# The keepers and the workers of this namespace reach the store. The numbers need no
# secret: every namespace may read them, for a Prometheus elsewhere.
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
{}spec:
  podSelector:
    matchLabels:
{}  policyTypes: [Ingress]
  ingress:
    - from:
        - podSelector: {{}}
      ports:
        - port: {PORT}
    - from:
        - namespaceSelector: {{}}
      ports:
        - port: {METRICS}
",
            self.meta(""),
            self.selector(6)
        )
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use clap::Parser;
    use rustvello::celler::KeeperSettings;

    use super::*;

    #[derive(Parser)]
    struct Line {
        #[command(flatten)]
        manifests: Manifests,
    }

    fn asked(more: &[&str]) -> Result<Manifests, clap::Error> {
        let mut args = vec!["manifests"];
        for usual in ["--name=shop", "--namespace=web", "--image=example.org/r:1"] {
            let option = usual.split_inclusive('=').next().unwrap();
            if !more.iter().any(|other| other.starts_with(option)) {
                args.push(usual);
            }
        }
        args.extend(more);
        Ok(Line::try_parse_from(args)?.manifests)
    }

    fn yaml(more: &[&str]) -> String {
        asked(more).unwrap().yaml()
    }

    fn part<'a>(yaml: &'a str, kind: &str) -> &'a str {
        let kind = format!("\nkind: {kind}\n");
        yaml.split("---\n")
            .find(|part| part.contains(&kind))
            .unwrap_or_else(|| panic!("no{kind}"))
    }

    #[test]
    fn celler_manifests_have_settings_that_a_keeper_takes() {
        let settings: KeeperSettings = toml::from_str(&asked(&[]).unwrap().toml()).unwrap();
        assert_eq!(settings.referee, "kubernetes:web/shop-celler");
        assert_eq!(settings.floor, 2);
        let refuge = Path::new("/var/lib/celler-refuge");
        assert_eq!(settings.store.refuge_folder.as_deref(), Some(refuge));
        assert!(
            settings.store.refuge_bytes <= 320 << 20,
            "more than the volume"
        );
        let one: KeeperSettings = toml::from_str(&asked(&["--keepers=1"]).unwrap().toml()).unwrap();
        assert_eq!(one.floor, 1, "submits of one keeper would wait for ever");
    }

    #[test]
    fn celler_manifests_have_budgets_that_fit_into_the_container() {
        let settings: KeeperSettings = toml::from_str(&asked(&[]).unwrap().toml()).unwrap();
        let yaml = yaml(&[]);
        let limits = part(&yaml, "StatefulSet").split("limits:").nth(1).unwrap();
        let limit = limits.split("memory: ").nth(1).unwrap().split("Gi").next();
        let limit = limit.unwrap().parse::<u64>().unwrap() << 30;
        let store = settings.store;
        // The largest parts that a keeper gives itself, see `care/machine.rs`.
        assert!(store.memory_bytes <= limit / 100 * 40);
        assert!(store.refuge_bytes <= limit / 100 * 9);
        assert!(store.cache_bytes <= limit / 100 * 4);
    }

    #[test]
    fn celler_manifests_keep_keepers_apart_and_away_from_etcd() {
        let usual = yaml(&["--storage-class=fast", "--storage=20Gi"]);
        let set = part(&usual, "StatefulSet");
        for line in [
            "\n  podManagementPolicy: Parallel\n",
            "\n  replicas: 3\n",
            "\n      affinity:\n",
            "\n        nodeAffinity:\n",
            "\n        podAntiAffinity:\n",
            "\n                  - key: node-role.kubernetes.io/etcd\n",
            "\n            - topologyKey: kubernetes.io/hostname\n",
            "\n        storageClassName: \"fast\"\n",
            "\n            storage: \"20Gi\"\n",
            "\n            - --address=$(POD_NAME).shop-celler.web.svc:7717\n",
        ] {
            assert!(set.contains(line), "{line:?} is not in\n{set}");
        }
        assert!(part(&usual, "Service").contains("\n  publishNotReadyAddresses: true\n"));
        let role = part(&usual, "Role");
        assert!(role.contains("resourceNames: [shop-celler]") && role.contains("[get, update]"));
        assert!(!usual.contains("NetworkPolicy"));
        assert!(
            !usual.contains("kind: Secret\n"),
            "a secret is no part of the output"
        );

        let other = yaml(&["--allow-control-plane", "--network-policy"]);
        assert!(!other.contains("nodeAffinity") && other.contains("podAntiAffinity"));
        assert!(part(&other, "NetworkPolicy").contains("- podSelector: {}\n"));
    }

    #[test]
    fn celler_manifests_have_no_tabs_and_whole_steps() {
        let yaml = yaml(&["--network-policy"]);
        for line in yaml.lines().filter(|line| !line.starts_with('#')) {
            let space = line.len() - line.trim_start_matches(' ').len();
            assert!(space % 2 == 0 && !line.contains('\t'), "{line:?}");
            assert_eq!(line.trim_end(), line);
        }
        for part in yaml.split("---\n").skip(1) {
            assert!(part.contains("\nkind: ") && part.contains("\n  name: shop-celler"));
        }
    }

    #[test]
    fn celler_manifests_refuse_what_would_break_the_yaml() {
        for wrong in [
            "--name=Shop",
            "--name=shop-",
            "--namespace=a b",
            "--image=a\"b",
            "--storage=",
            "--keepers=4",
        ] {
            assert!(asked(&[wrong]).is_err(), "{wrong}");
        }
    }
}

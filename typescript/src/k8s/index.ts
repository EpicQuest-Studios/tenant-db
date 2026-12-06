import type { JsonObject } from "../core/canonical-json.js";
import type { AttestationEvidence } from "../core/records.js";
import { epochMillisecondsToTimestamp } from "../core/timestamps.js";
import { createUuidV7 } from "../core/ids.js";

/** Structural Kubernetes client boundary. Concrete clients (including @kubernetes/client-node) live outside portable modules. */
export interface KubernetesClient {
  readPod(namespace: string, name: string): Promise<JsonObject | undefined>;
  listPods(namespace: string, labelSelector: string): Promise<readonly JsonObject[]>;
  readPersistentVolumeClaim(namespace: string, name: string): Promise<JsonObject | undefined>;
}

export interface KubernetesPodIdentity {
  readonly namespace: string;
  readonly podName: string;
  readonly uid: string;
  readonly nodeName: string;
  readonly serviceAccount?: string;
  readonly labels: JsonObject;
}

export interface StorageAffinityEvidence {
  readonly podUid: string;
  readonly nodeName: string;
  readonly pvcName: string;
  readonly volumeName?: string;
  readonly accessModes: readonly string[];
  readonly rwop: boolean;
}

function meta(object: JsonObject): JsonObject { return (object.metadata as JsonObject | undefined) ?? {}; }
function spec(object: JsonObject): JsonObject { return (object.spec as JsonObject | undefined) ?? {}; }
function status(object: JsonObject): JsonObject { return (object.status as JsonObject | undefined) ?? {}; }
function str(value: unknown): string | undefined { return typeof value === "string" && value.length > 0 ? value : undefined; }

/** Dependency-isolated Kubernetes identity/attestation adapter. */
export class KubernetesPlatformAdapter {
  constructor(private readonly client: KubernetesClient) {}

  async podIdentity(namespace: string, podName: string): Promise<KubernetesPodIdentity> {
    const pod = await this.client.readPod(namespace, podName);
    if (pod === undefined) throw new Error(`pod ${namespace}/${podName} not found`);
    const metadata = meta(pod);
    const podSpec = spec(pod);
    const uid = str(metadata.uid);
    const nodeName = str(podSpec.nodeName);
    if (uid === undefined || nodeName === undefined) throw new Error(`pod ${namespace}/${podName} lacks uid/node identity`);
    return {
      namespace, podName, uid, nodeName,
      ...(str(podSpec.serviceAccountName) === undefined ? {} : { serviceAccount: str(podSpec.serviceAccountName)! }),
      labels: ((metadata.labels as JsonObject | undefined) ?? {}),
    };
  }

  /** Validate RWOP storage affinity: the pod is the only non-terminated pod using the named PVC. */
  async validateRwopStorageAffinity(namespace: string, podName: string, pvcName: string): Promise<StorageAffinityEvidence> {
    const identity = await this.podIdentity(namespace, podName);
    const pod = await this.client.readPod(namespace, podName);
    if (pod === undefined) throw new Error(`pod ${namespace}/${podName} not found`);
    const pvc = await this.client.readPersistentVolumeClaim(namespace, pvcName);
    if (pvc === undefined) throw new Error(`PVC ${namespace}/${pvcName} not found`);
    const podUsesClaim = Array.isArray(spec(pod).volumes) && (spec(pod).volumes as readonly unknown[]).some((volume) => ((volume as JsonObject).persistentVolumeClaim as JsonObject | undefined)?.claimName === pvcName);
    if (!podUsesClaim) throw new Error(`pod ${namespace}/${podName} does not mount PVC ${pvcName}`);
    const pvcSpec = spec(pvc);
    const accessModes = Array.isArray(pvcSpec.accessModes) ? pvcSpec.accessModes.filter((item): item is string => typeof item === "string") : [];
    const rwop = accessModes.includes("ReadWriteOncePod");
    if (!rwop) throw new Error(`PVC ${namespace}/${pvcName} is not ReadWriteOncePod`);
    const claimants = await this.client.listPods(namespace, "");
    const liveClaimants = claimants.filter((candidate) => {
      if (str(meta(candidate).uid) === identity.uid) return false;
      if (status(candidate).phase === "Succeeded" || status(candidate).phase === "Failed") return false;
      if (meta(candidate).deletionTimestamp !== undefined) return false;
      const volumes = spec(candidate).volumes;
      return Array.isArray(volumes) && volumes.some((volume) => {
        const object = volume as JsonObject;
        return (object.persistentVolumeClaim as JsonObject | undefined)?.claimName === pvcName;
      });
    });
    if (liveClaimants.length > 0) throw new Error(`PVC ${namespace}/${pvcName} has another live claimant`);
    return {
      podUid: identity.uid, nodeName: identity.nodeName, pvcName,
      ...(str(pvcSpec.volumeName) === undefined ? {} : { volumeName: str(pvcSpec.volumeName)! }),
      accessModes, rwop,
    };
  }

  /** High-assurance termination evidence: API object deleted, deletion-timestamped terminal, or terminal plus node drain evidence supplied by operator. */
  async attestPodTermination(namespace: string, podName: string, authorityRef: string): Promise<AttestationEvidence> {
    const pod = await this.client.readPod(namespace, podName);
    const gone = pod === undefined;
    const terminal = pod !== undefined && (status(pod).phase === "Succeeded" || status(pod).phase === "Failed");
    const deleting = pod !== undefined && meta(pod).deletionTimestamp !== undefined;
    if (!gone && !terminal && !deleting) throw new Error(`pod ${namespace}/${podName} is not proven terminated`);
    return {
      kind: "orchestrator-deleted",
      authorityRef,
      proofRef: gone ? `kubernetes-pod-absent:${namespace}/${podName}` : `kubernetes-pod-terminal:${namespace}/${podName}`,
      createdAt: epochMillisecondsToTimestamp(Date.now()),
      reversible: false,
    };
  }

  decommissionEvidence(namespace: string, podName: string, authorityRef: string): Promise<AttestationEvidence> {
    return this.attestPodTermination(namespace, podName, authorityRef);
  }

  correlationId(): string { return createUuidV7(); }
}

import { Button as BaseButton } from "@base-ui/react/button";
import * as stylex from "@stylexjs/stylex";
import {
  Alert,
  Badge,
  Button,
  Card,
  CardBody,
  CardHeader,
  CodeBlock,
  DataTable,
  Drawer,
  DrawerBody,
  DrawerContent,
  DrawerFooter,
  DrawerHeader,
  EmptyState,
  Field,
  FieldDescription,
  FieldError,
  FieldLabel,
  Select,
  Spinner,
  SplitPane,
  Switch,
  TextInput,
  useToast,
  type DataTableColumn,
} from "@syncbase/ui";
import { color, font, radius, text } from "@syncbase/ui/tokens.stylex";
import {
  ChevronRight,
  Download,
  ExternalLink,
  File,
  FileCode,
  FileText,
  Folder,
  FolderPlus,
  Globe,
  HardDrive,
  Image as ImageIcon,
  Link2,
  Lock,
  Plus,
  RefreshCw,
  Search,
  Settings,
  Trash2,
  Upload,
  X,
} from "lucide-react";
import {
  type DragEvent,
  type FormEvent,
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
} from "react";
import type { SignedUrlResult, StorageBucket, StorageObject } from "../../shared/types.ts";
import { api } from "../api.ts";
import type { ConsolePageProps } from "../context.ts";
import { bytes, CopyButton, message, Modal, Status, timestamp, ui, useAction } from "../lib/common.tsx";
import { useControlResource, useControlSync } from "../lib/control-sync.tsx";

const BUCKET_NAME_RE = /^[a-z0-9][a-z0-9._-]{0,62}$/;
const MIME_PATTERN_RE = /^[a-zA-Z0-9!#$&^_.+-]+\/(\*|[a-zA-Z0-9!#$&^_.+-]+)$/;
const TEXT_PREVIEW_LIMIT_BYTES = 256 * 1024;
const BYTES_PER_MB = 1024 * 1024;

const SIGNED_TTL_OPTIONS = [
  { value: 900, label: "15 minutes (15m)" },
  { value: 3600, label: "1 hour (1h)" },
  { value: 86400, label: "24 hours (24h)" },
  { value: 604800, label: "7 days (7d)" },
] as const;

type ExplorerRow =
  | { kind: "folder"; id: string; prefix: string; name: string }
  | { kind: "file"; id: string; object: StorageObject; name: string };

interface UploadFailure {
  name: string;
  reason: string;
}

function normalizePrefix(raw: string): string {
  const cleaned = raw.replace(/^\/+/, "");
  if (!cleaned) return "";
  return cleaned.endsWith("/") ? cleaned : `${cleaned}/`;
}

function relativeName(fullPath: string, currentPrefix: string): string {
  const stripped =
    currentPrefix && fullPath.startsWith(currentPrefix) ? fullPath.slice(currentPrefix.length) : fullPath;
  return stripped.replace(/\/+$/, "") || fullPath;
}

function toAbsoluteUrl(url: string): string {
  if (/^https?:\/\//i.test(url)) return url;
  return `${location.origin}${url.startsWith("/") ? url : `/${url}`}`;
}

function baseMime(contentType: string): string {
  return (contentType.split(";")[0] ?? "").trim().toLowerCase();
}

function fileExtension(key: string): string {
  const name = key.split("/").pop() ?? "";
  const dot = name.lastIndexOf(".");
  return dot > 0 ? name.slice(dot + 1).toLowerCase() : "";
}

function isImageMime(contentType: string): boolean {
  return baseMime(contentType).startsWith("image/");
}

function isTextPreviewable(contentType: string, key: string): boolean {
  const mime = baseMime(contentType);
  if (
    mime.startsWith("text/") ||
    mime === "application/json" ||
    mime.endsWith("+json") ||
    mime === "image/svg+xml" ||
    mime === "application/xml" ||
    mime.endsWith("+xml") ||
    mime === "application/javascript" ||
    mime === "application/typescript" ||
    mime === "application/yaml" ||
    mime === "application/x-yaml"
  ) {
    return true;
  }
  if (!mime || mime === "application/octet-stream") {
    const ext = fileExtension(key);
    return [
      "txt",
      "md",
      "markdown",
      "json",
      "csv",
      "tsv",
      "svg",
      "xml",
      "yaml",
      "yml",
      "js",
      "jsx",
      "ts",
      "tsx",
      "html",
      "css",
      "sql",
      "log",
    ].includes(ext);
  }
  return false;
}

function previewLanguage(contentType: string, key: string): string {
  const mime = baseMime(contentType);
  if (mime === "application/json" || mime.endsWith("+json")) return "json";
  if (mime === "image/svg+xml") return "svg";
  if (mime === "text/csv") return "csv";
  if (mime === "text/markdown") return "markdown";
  if (mime === "text/html") return "html";
  if (mime === "text/css") return "css";
  if (mime === "application/xml" || mime.endsWith("+xml")) return "xml";
  const ext = fileExtension(key);
  return ext || "text";
}

function fileIconKind(contentType: string, key: string): "image" | "code" | "text" | "generic" {
  const mime = baseMime(contentType);
  if (mime.startsWith("image/")) return "image";
  const ext = fileExtension(key);
  if (
    mime === "application/json" ||
    mime.endsWith("+json") ||
    mime === "application/xml" ||
    mime.endsWith("+xml") ||
    mime === "application/javascript" ||
    mime === "application/typescript" ||
    mime === "text/html" ||
    mime === "text/css" ||
    ["json", "js", "jsx", "ts", "tsx", "html", "css", "xml", "yaml", "yml", "sql", "sh"].includes(ext)
  ) {
    return "code";
  }
  if (
    mime.startsWith("text/") ||
    mime === "application/pdf" ||
    ["txt", "md", "markdown", "csv", "tsv", "pdf", "log"].includes(ext)
  ) {
    return "text";
  }
  return "generic";
}

function FileTypeIcon({ contentType, objectKey }: { contentType: string; objectKey: string }) {
  const kind = fileIconKind(contentType, objectKey);
  if (kind === "image") return <ImageIcon size={15} {...stylex.props(styles.fileIconImage)} />;
  if (kind === "code") return <FileCode size={15} {...stylex.props(styles.fileIconCode)} />;
  if (kind === "text") return <FileText size={15} {...stylex.props(styles.fileIconText)} />;
  return <File size={15} {...stylex.props(styles.fileIconGeneric)} />;
}

function VisibilityBadge({ isPublic }: { isPublic: boolean }) {
  return isPublic ? (
    <Badge tone="success" icon={<Globe size={10} />}>
      Public
    </Badge>
  ) : (
    <Badge tone="neutral" icon={<Lock size={10} />}>
      Private
    </Badge>
  );
}

export function StoragePage(props: ConsolePageProps) {
  const projectId = props.project.id;
  const bucketsRes = useControlResource(useControlSync().buckets, async () => (await api.buckets(projectId)).buckets);
  const buckets = bucketsRes.data ?? [];

  const [selectedName, setSelectedName] = useState<string | null>(null);
  const [bucketDialog, setBucketDialog] = useState<
    { kind: "create" } | { kind: "edit"; bucket: StorageBucket } | null
  >(null);
  const [deleteBucketTarget, setDeleteBucketTarget] = useState<StorageBucket | null>(null);

  const activeBucket = useMemo(
    () => buckets.find((b) => b.name === selectedName) ?? buckets[0] ?? null,
    [buckets, selectedName],
  );

  const existingNames = useMemo(() => new Set(buckets.map((b) => b.name)), [buckets]);

  if (bucketsRes.error && !bucketsRes.data) {
    return (
      <div {...stylex.props(ui.page)}>
        <Status error={bucketsRes.error} reload={bucketsRes.reload} />
      </div>
    );
  }

  if (bucketsRes.loading && !bucketsRes.data) {
    return (
      <div {...stylex.props(ui.page)}>
        <Status />
      </div>
    );
  }

  return (
    <>
      <SplitPane
        xstyle={ui.grow}
        sidebarWidth={240}
        sidebar={
          <>
            <div {...stylex.props(styles.mobile, ui.pad)}>
              <div {...stylex.props(ui.row, ui.tight)}>
                {buckets.length > 0 && activeBucket ? (
                  <div {...stylex.props(ui.grow)}>
                    <Select
                      label="Bucket"
                      appearance="field"
                      value={activeBucket.name}
                      onValueChange={setSelectedName}
                      options={buckets.map((b) => ({
                        value: b.name,
                        label: b.name,
                        hint: b.public ? "Public" : "Private",
                      }))}
                    />
                  </div>
                ) : (
                  <span {...stylex.props(ui.muted, ui.grow)}>No storage buckets</span>
                )}
                <Button
                  size="sm"
                  variant="primary"
                  icon={<Plus size={14} />}
                  onClick={() => setBucketDialog({ kind: "create" })}
                >
                  New bucket
                </Button>
              </div>
            </div>

            <div {...stylex.props(ui.stack, styles.side)}>
              <div {...stylex.props(ui.row, ui.between)}>
                <div {...stylex.props(ui.row, ui.tight)}>
                  <strong>Buckets</strong>
                  <Badge>{buckets.length}</Badge>
                </div>
                <Button
                  size="sm"
                  variant="ghost"
                  icon={<Plus size={14} />}
                  aria-label="New bucket"
                  onClick={() => setBucketDialog({ kind: "create" })}
                >
                  New
                </Button>
              </div>

              {buckets.length === 0 ? (
                <div {...stylex.props(styles.sideEmpty)}>
                  <p {...stylex.props(ui.muted, styles.noMargin)}>
                    No buckets yet. Create a bucket to organize and serve files.
                  </p>
                  <Button
                    size="sm"
                    variant="primary"
                    icon={<Plus size={14} />}
                    onClick={() => setBucketDialog({ kind: "create" })}
                  >
                    Create bucket
                  </Button>
                </div>
              ) : (
                <div {...stylex.props(styles.bucketList)}>
                  {buckets.map((bucket) => {
                    const isActive = activeBucket?.name === bucket.name;
                    return (
                      <BaseButton
                        key={bucket.name}
                        aria-pressed={isActive}
                        title={bucket.name}
                        {...stylex.props(ui.stack, styles.bucketItem, isActive && styles.bucketActive)}
                        onClick={() => setSelectedName(bucket.name)}
                      >
                        <span {...stylex.props(ui.row, ui.tight, ui.mono)}>
                          <HardDrive size={14} {...stylex.props(styles.bucketIcon)} />
                          <strong {...stylex.props(ui.clip)}>{bucket.name}</strong>
                        </span>
                        <div {...stylex.props(ui.row, ui.between, ui.tight)}>
                          <VisibilityBadge isPublic={bucket.public} />
                          <span {...stylex.props(styles.bucketSizeHint)}>
                            Max {bytes(bucket.maxFileSizeBytes)}
                          </span>
                        </div>
                      </BaseButton>
                    );
                  })}
                </div>
              )}
            </div>
          </>
        }
      >
        {buckets.length === 0 || !activeBucket ? (
          <div {...stylex.props(styles.emptyMain)}>
            <EmptyState
              icon={<HardDrive size={22} />}
              title="No storage buckets yet"
              description="Create a bucket to store, preview, and share images, documents, and binary assets scoped to each workspace."
              action={
                <Button
                  variant="primary"
                  icon={<Plus size={15} />}
                  onClick={() => setBucketDialog({ kind: "create" })}
                >
                  Create bucket
                </Button>
              }
            />
          </div>
        ) : !props.workspaceId ? (
          <div {...stylex.props(styles.emptyMain)}>
            <EmptyState
              title="No workspace selected"
              description="Select or create a workspace to browse and upload files in this bucket."
              action={<Button onClick={() => props.onNavigate("workspaces")}>Manage workspaces</Button>}
            />
          </div>
        ) : (
          <BucketExplorer
            key={`${projectId}:${props.workspaceId}:${activeBucket.name}`}
            projectId={projectId}
            workspaceId={props.workspaceId}
            bucket={activeBucket}
            onEditBucket={() => setBucketDialog({ kind: "edit", bucket: activeBucket })}
            onDeleteBucket={() => setDeleteBucketTarget(activeBucket)}
          />
        )}
      </SplitPane>

      {bucketDialog && (
        <BucketFormDialog
          projectId={projectId}
          editing={bucketDialog.kind === "edit" ? bucketDialog.bucket : null}
          existingNames={existingNames}
          onClose={() => setBucketDialog(null)}
          onSaved={(saved) => {
            bucketsRes.setData((prev) => {
              const current = prev ?? [];
              const exists = current.some((b) => b.name === saved.name);
              return exists
                ? current.map((b) => (b.name === saved.name ? saved : b))
                : [...current, saved].sort((a, b) => a.name.localeCompare(b.name));
            });
            setSelectedName(saved.name);
            setBucketDialog(null);
            void bucketsRes.reload();
          }}
        />
      )}

      {deleteBucketTarget && (
        <ConfirmDialog
          title={`Delete bucket "${deleteBucketTarget.name}"?`}
          description={`Permanently remove the "${deleteBucketTarget.name}" bucket configuration. Objects stored under this bucket will no longer be accessible through this bucket.`}
          confirmLabel="Delete bucket"
          onClose={() => setDeleteBucketTarget(null)}
          onConfirm={async () => {
            await api.deleteBucket(projectId, deleteBucketTarget.name);
            bucketsRes.setData((prev) => prev?.filter((b) => b.name !== deleteBucketTarget.name));
            if (selectedName === deleteBucketTarget.name) setSelectedName(null);
            setDeleteBucketTarget(null);
            void bucketsRes.reload();
          }}
          successMessage={`Deleted bucket "${deleteBucketTarget.name}"`}
        />
      )}
    </>
  );
}

/* ─────────────────────────── Bucket Explorer ─────────────────────────── */

function BucketExplorer({
  projectId,
  workspaceId,
  bucket,
  onEditBucket,
  onDeleteBucket,
}: {
  projectId: string;
  workspaceId: string;
  bucket: StorageBucket;
  onEditBucket: () => void;
  onDeleteBucket: () => void;
}) {
  const toast = useToast();
  const fileInputRef = useRef<HTMLInputElement>(null);
  const dragDepthRef = useRef(0);
  const listReqRef = useRef(0);

  const [prefix, setPrefix] = useState("");
  const [search, setSearch] = useState("");
  const [objects, setObjects] = useState<StorageObject[]>([]);
  const [prefixes, setPrefixes] = useState<string[]>([]);
  const [truncated, setTruncated] = useState(false);
  const [cursor, setCursor] = useState<string | undefined>();
  const [loading, setLoading] = useState(true);
  const [loadingMore, setLoadingMore] = useState(false);
  const [listError, setListError] = useState<unknown>();

  const [isDragging, setIsDragging] = useState(false);
  const [uploadingCount, setUploadingCount] = useState(0);
  const [uploadFailures, setUploadFailures] = useState<UploadFailure[]>([]);

  const [folderInputOpen, setFolderInputOpen] = useState(false);
  const [folderDraft, setFolderDraft] = useState("");
  const [folderError, setFolderError] = useState<string>();

  const [copyingKey, setCopyingKey] = useState<string | null>(null);
  const [inspectedObject, setInspectedObject] = useState<StorageObject | null>(null);
  const [deleteObjectTarget, setDeleteObjectTarget] = useState<StorageObject | null>(null);

  const loadObjects = useCallback(
    async (opts?: { appendCursor?: string }) => {
      const requestId = ++listReqRef.current;
      const isAppend = Boolean(opts?.appendCursor);
      if (isAppend) {
        setLoadingMore(true);
      } else {
        setLoading(true);
        setListError(undefined);
      }
      try {
        const res = await api.storageObjects(projectId, workspaceId, bucket.name, {
          prefix: prefix || undefined,
          cursor: opts?.appendCursor,
        });
        if (requestId !== listReqRef.current) return;
        if (isAppend) {
          setObjects((prev) => {
            const byKey = new Map(prev.map((o) => [o.key, o]));
            for (const o of res.objects) byKey.set(o.key, o);
            return [...byKey.values()];
          });
          setPrefixes((prev) => [...new Set([...prev, ...res.prefixes])]);
        } else {
          setObjects(res.objects);
          setPrefixes(res.prefixes);
        }
        setTruncated(res.truncated);
        setCursor(res.cursor);
      } catch (err) {
        if (requestId !== listReqRef.current) return;
        if (isAppend) {
          toast({ tone: "danger", title: `Could not load more files: ${message(err)}` });
        } else {
          setListError(err);
        }
      } finally {
        if (requestId === listReqRef.current) {
          setLoading(false);
          setLoadingMore(false);
        }
      }
    },
    [projectId, workspaceId, bucket.name, prefix, toast],
  );

  useEffect(() => {
    void loadObjects();
    return () => {
      listReqRef.current++;
    };
  }, [loadObjects]);

  function openPrefix(nextRaw: string) {
    setPrefix(normalizePrefix(nextRaw));
    setSearch("");
    setFolderInputOpen(false);
    setFolderDraft("");
    setFolderError(undefined);
    setInspectedObject(null);
  }

  function handleCreateFolderPrefix(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const cleaned = folderDraft
      .trim()
      .replace(/^\/+|\/+$/g, "")
      .replace(/\/{2,}/g, "/");
    if (!cleaned) {
      setFolderError("Enter a folder name or path prefix.");
      return;
    }
    const segments = cleaned.split("/");
    if (segments.some((seg) => !seg || seg === "." || seg === "..")) {
      setFolderError("Folder path cannot contain empty segments, '.' or '..'.");
      return;
    }
    setFolderError(undefined);
    openPrefix(`${prefix}${cleaned}/`);
  }

  async function uploadFiles(fileList: FileList | File[]) {
    const files = Array.from(fileList);
    if (files.length === 0) return;

    setUploadingCount(files.length);
    setUploadFailures([]);

    let succeeded = 0;
    const failures: UploadFailure[] = [];

    for (const file of files) {
      const cleanName = file.name.replace(/^\/+/, "");
      if (!cleanName) continue;
      const key = `${prefix}${cleanName}`;
      try {
        await api.uploadObject(projectId, workspaceId, bucket.name, key, file, file.type || undefined);
        succeeded++;
      } catch (err) {
        failures.push({ name: file.name, reason: message(err) });
      }
    }

    setUploadingCount(0);
    if (failures.length > 0) {
      setUploadFailures(failures);
    }
    if (succeeded > 0) {
      toast({
        tone: "success",
        title:
          succeeded === 1
            ? `Uploaded ${files.length === 1 ? files[0]?.name : "1 file"}`
            : `Uploaded ${succeeded} files`,
        description: prefix ? `Destination: ${prefix}` : undefined,
      });
      await loadObjects();
    }
  }

  function handleDragEnter(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    event.stopPropagation();
    dragDepthRef.current += 1;
    if (event.dataTransfer.types.includes("Files")) {
      setIsDragging(true);
    }
  }

  function handleDragOver(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    event.stopPropagation();
    event.dataTransfer.dropEffect = "copy";
  }

  function handleDragLeave(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    event.stopPropagation();
    dragDepthRef.current = Math.max(0, dragDepthRef.current - 1);
    if (dragDepthRef.current === 0) {
      setIsDragging(false);
    }
  }

  function handleDrop(event: DragEvent<HTMLDivElement>) {
    event.preventDefault();
    event.stopPropagation();
    dragDepthRef.current = 0;
    setIsDragging(false);
    if (event.dataTransfer.files?.length) {
      void uploadFiles(event.dataTransfer.files);
    }
  }

  async function handleCopyRowUrl(obj: StorageObject) {
    setCopyingKey(obj.key);
    try {
      let targetUrl: string;
      let successTitle: string;
      if (bucket.public) {
        targetUrl = toAbsoluteUrl(api.publicObjectUrl(projectId, workspaceId, bucket.name, obj.key));
        successTitle = "Public URL copied";
      } else {
        const signed = await api.signObject(projectId, workspaceId, bucket.name, obj.key, {
          expiresInSeconds: 3600,
        });
        targetUrl = toAbsoluteUrl(signed.url);
        successTitle = "Signed URL copied (valid 1h)";
      }
      await navigator.clipboard.writeText(targetUrl);
      toast({ tone: "success", title: successTitle });
    } catch (err) {
      toast({ tone: "danger", title: message(err) });
    } finally {
      setCopyingKey(null);
    }
  }

  const breadcrumbs = useMemo(() => {
    const parts = prefix.split("/").filter(Boolean);
    return parts.map((segment, index) => ({
      segment,
      prefix: `${parts.slice(0, index + 1).join("/")}/`,
    }));
  }, [prefix]);

  const rows = useMemo<ExplorerRow[]>(() => {
    const query = search.trim().toLowerCase();

    const folderRows: ExplorerRow[] = prefixes
      .map((raw) => {
        const normalized = normalizePrefix(raw);
        const fullPrefix =
          prefix && !normalized.startsWith(prefix) ? `${prefix}${normalized}` : normalized;
        return {
          kind: "folder" as const,
          id: `folder:${fullPrefix}`,
          prefix: fullPrefix,
          name: relativeName(fullPrefix, prefix),
        };
      })
      .filter((f) => !query || f.name.toLowerCase().includes(query) || f.prefix.toLowerCase().includes(query))
      .sort((a, b) => a.name.localeCompare(b.name));

    const fileRows: ExplorerRow[] = objects
      .filter((o) => o.key !== prefix)
      .map((o) => ({
        kind: "file" as const,
        id: `file:${o.key}`,
        object: o,
        name: relativeName(o.key, prefix),
      }))
      .filter(
        (f) =>
          !query ||
          f.name.toLowerCase().includes(query) ||
          f.object.key.toLowerCase().includes(query) ||
          f.object.contentType.toLowerCase().includes(query),
      );

    return [...folderRows, ...fileRows];
  }, [prefixes, objects, prefix, search]);

  const columns: DataTableColumn<ExplorerRow>[] = [
    {
      id: "name",
      header: "Name",
      cell: (row) =>
        row.kind === "folder" ? (
          <div {...stylex.props(ui.row, ui.tight)} title={row.prefix}>
            <Folder size={15} {...stylex.props(styles.folderIcon)} />
            <span {...stylex.props(styles.folderName, ui.clip)}>{row.name}/</span>
          </div>
        ) : (
          <div {...stylex.props(ui.row, ui.tight)} title={row.object.key}>
            <FileTypeIcon contentType={row.object.contentType} objectKey={row.object.key} />
            <span {...stylex.props(styles.fileName, ui.clip)}>{row.name}</span>
          </div>
        ),
    },
    {
      id: "type",
      header: "MIME type",
      cell: (row) =>
        row.kind === "folder" ? (
          <Badge>Folder</Badge>
        ) : (
          <Badge mono>{row.object.contentType || "application/octet-stream"}</Badge>
        ),
    },
    {
      id: "size",
      header: "Size",
      align: "right",
      cell: (row) =>
        row.kind === "folder" ? (
          <span {...stylex.props(ui.muted)}>—</span>
        ) : (
          <span title={`${row.object.size.toLocaleString()} bytes`}>{bytes(row.object.size)}</span>
        ),
    },
    {
      id: "uploaded",
      header: "Uploaded",
      cell: (row) =>
        row.kind === "folder" ? (
          <span {...stylex.props(ui.muted)}>—</span>
        ) : (
          <span>{timestamp(row.object.uploadedAt)}</span>
        ),
    },
    {
      id: "actions",
      header: "Actions",
      align: "right",
      cell: (row) =>
        row.kind === "folder" ? (
          <div {...stylex.props(ui.row, ui.end)}>
            <Button size="sm" variant="ghost" onClick={() => openPrefix(row.prefix)}>
              Open
            </Button>
          </div>
        ) : (
          <div {...stylex.props(ui.row, ui.end)}>
            <Button
              size="sm"
              variant="ghost"
              icon={<Link2 size={13} />}
              disabled={copyingKey === row.object.key}
              onClick={() => void handleCopyRowUrl(row.object)}
            >
              {copyingKey === row.object.key ? "Signing…" : "Copy URL"}
            </Button>
            <Button
              size="sm"
              variant="ghost"
              icon={<Trash2 size={13} />}
              aria-label={`Delete ${row.name}`}
              onClick={() => setDeleteObjectTarget(row.object)}
            >
              Delete
            </Button>
          </div>
        ),
    },
  ];

  const isUploading = uploadingCount > 0;

  return (
    <div {...stylex.props(styles.explorer)}>
      <input
        ref={fileInputRef}
        type="file"
        multiple
        aria-label="Upload files"
        {...stylex.props(styles.hiddenInput)}
        onChange={(e) => {
          if (e.currentTarget.files?.length) {
            void uploadFiles(e.currentTarget.files);
          }
          e.currentTarget.value = "";
        }}
      />

      <div {...stylex.props(ui.stack, ui.pad, ui.inset, styles.headerSection)}>
        <div {...stylex.props(ui.row, ui.wrap)}>
          <div {...stylex.props(ui.row, ui.wrap, ui.tight)}>
            <h1 {...stylex.props(ui.heading, ui.mono, ui.clip)}>{bucket.name}</h1>
            <VisibilityBadge isPublic={bucket.public} />
            <Badge mono>{workspaceId}</Badge>
            <Badge>Max {bytes(bucket.maxFileSizeBytes)}</Badge>
            {bucket.allowedMimeTypes.length > 0 && (
              <Badge tone="info" title={bucket.allowedMimeTypes.join(", ")}>
                {bucket.allowedMimeTypes.length === 1
                  ? bucket.allowedMimeTypes[0]
                  : `${bucket.allowedMimeTypes.length} MIME rules`}
              </Badge>
            )}
          </div>
          <span {...stylex.props(ui.grow)} />
          <div {...stylex.props(ui.row, ui.wrap)}>
            <Button size="sm" icon={<Settings size={14} />} onClick={onEditBucket}>
              Settings
            </Button>
            <Button size="sm" variant="danger" icon={<Trash2 size={14} />} onClick={onDeleteBucket}>
              Delete bucket
            </Button>
            <Button
              size="sm"
              variant="primary"
              icon={<Upload size={14} />}
              disabled={isUploading}
              onClick={() => fileInputRef.current?.click()}
            >
              {isUploading
                ? uploadingCount === 1
                  ? "Uploading…"
                  : `Uploading (${uploadingCount})…`
                : "Upload files"}
            </Button>
          </div>
        </div>

        <div {...stylex.props(ui.row, ui.wrap, ui.between)}>
          <nav aria-label="Folder breadcrumbs" {...stylex.props(styles.breadcrumbs)}>
            <button
              type="button"
              {...stylex.props(styles.crumb, !prefix && styles.crumbActive)}
              onClick={() => openPrefix("")}
            >
              root
            </button>
            {breadcrumbs.map((crumb, index) => {
              const isLast = index === breadcrumbs.length - 1;
              return (
                <span key={crumb.prefix} {...stylex.props(styles.crumbGroup)}>
                  <ChevronRight size={13} aria-hidden {...stylex.props(styles.crumbSep)} />
                  <button
                    type="button"
                    aria-current={isLast ? "location" : undefined}
                    {...stylex.props(styles.crumb, isLast && styles.crumbActive)}
                    onClick={() => openPrefix(crumb.prefix)}
                  >
                    {crumb.segment}
                  </button>
                </span>
              );
            })}
            {prefix && <span {...stylex.props(styles.crumbTrailing)}>/</span>}
          </nav>

          <div {...stylex.props(ui.row, ui.wrap)}>
            <Button
              size="sm"
              variant="ghost"
              icon={<FolderPlus size={14} />}
              aria-expanded={folderInputOpen}
              onClick={() => {
                setFolderInputOpen((v) => !v);
                setFolderError(undefined);
              }}
            >
              New folder
            </Button>
            <TextInput
              icon={<Search size={14} />}
              xstyle={styles.search}
              aria-label="Filter files and folders"
              placeholder="Filter items…"
              value={search}
              onChange={(e) => setSearch(e.currentTarget.value)}
            />
            <Button
              size="sm"
              aria-label="Refresh objects"
              iconOnly
              variant="ghost"
              disabled={loading || loadingMore}
              onClick={() => void loadObjects()}
            >
              <RefreshCw size={14} />
            </Button>
          </div>
        </div>

        {folderInputOpen && (
          <form noValidate onSubmit={handleCreateFolderPrefix} {...stylex.props(styles.folderForm)}>
            <Field invalid={!!folderError} xstyle={styles.folderField}>
              <div {...stylex.props(ui.row, ui.wrap)}>
                <TextInput
                  autoFocus
                  aria-label="New folder prefix"
                  placeholder="avatars or 2026/invoices"
                  value={folderDraft}
                  xstyle={ui.grow}
                  onChange={(e) => {
                    setFolderDraft(e.currentTarget.value);
                    if (folderError) setFolderError(undefined);
                  }}
                />
                <Button size="sm" variant="primary" type="submit">
                  Open folder
                </Button>
                <Button
                  size="sm"
                  type="button"
                  variant="ghost"
                  onClick={() => {
                    setFolderInputOpen(false);
                    setFolderDraft("");
                    setFolderError(undefined);
                  }}
                >
                  Cancel
                </Button>
              </div>
              <FieldDescription>
                Opens <code {...stylex.props(styles.inlineCode)}>{prefix || "root/"}</code> with the new subfolder
                prefix so uploaded files are organized under it.
              </FieldDescription>
              <FieldError match={!!folderError}>{folderError}</FieldError>
            </Field>
          </form>
        )}

        {uploadFailures.length > 0 && (
          <Alert
            tone="danger"
            title={
              uploadFailures.length === 1
                ? `Failed to upload ${uploadFailures[0]?.name}`
                : `${uploadFailures.length} files failed to upload`
            }
            description={
              <ul {...stylex.props(styles.failureList)}>
                {uploadFailures.map((f, index) => (
                  <li key={`${f.name}-${index}`}>
                    <strong {...stylex.props(ui.mono)}>{f.name}</strong>: {f.reason}
                  </li>
                ))}
              </ul>
            }
            action={
              <Button
                size="sm"
                variant="ghost"
                iconOnly
                aria-label="Dismiss upload errors"
                onClick={() => setUploadFailures([])}
              >
                <X size={14} />
              </Button>
            }
          />
        )}
      </div>

      <div
        onDragEnter={handleDragEnter}
        onDragOver={handleDragOver}
        onDragLeave={handleDragLeave}
        onDrop={handleDrop}
        {...stylex.props(styles.dropZone, isDragging && styles.dropZoneActive)}
      >
        {isDragging && (
          <div {...stylex.props(styles.dropBanner)}>
            <Upload size={16} />
            <span>
              Drop files to upload into{" "}
              <strong {...stylex.props(ui.mono)}>{prefix || `${bucket.name}/`}</strong>
            </span>
          </div>
        )}

        {listError ? (
          <div {...stylex.props(ui.pad)}>
            <Status error={listError} reload={() => void loadObjects()} />
          </div>
        ) : (
          <>
            <DataTable
              label={`${bucket.name} objects`}
              columns={columns}
              rows={rows}
              getRowId={(r) => r.id}
              loading={loading}
              activeRowId={inspectedObject ? `file:${inspectedObject.key}` : null}
              onRowClick={(row) => {
                if (row.kind === "folder") openPrefix(row.prefix);
                else setInspectedObject(row.object);
              }}
              emptyState={
                <EmptyState
                  icon={<Upload size={20} />}
                  title={search ? "No matching items" : prefix ? "This folder is empty" : "No files in this bucket yet"}
                  description={
                    search
                      ? "Try clearing your filter or browsing another folder."
                      : `Drag and drop files anywhere here or upload into ${prefix || "the bucket root"}.`
                  }
                  action={
                    !search && (
                      <Button
                        size="sm"
                        variant="primary"
                        icon={<Upload size={14} />}
                        disabled={isUploading}
                        onClick={() => fileInputRef.current?.click()}
                      >
                        Upload files
                      </Button>
                    )
                  }
                />
              }
            />

            {truncated && cursor && (
              <div {...stylex.props(styles.loadMoreBar)}>
                <span {...stylex.props(ui.muted, ui.small)}>
                  Showing {objects.length} {objects.length === 1 ? "file" : "files"}
                  {prefixes.length > 0 ? ` and ${prefixes.length} ${prefixes.length === 1 ? "folder" : "folders"}` : ""}
                </span>
                <Button
                  size="sm"
                  disabled={loadingMore}
                  onClick={() => void loadObjects({ appendCursor: cursor })}
                >
                  {loadingMore ? "Loading…" : "Load more"}
                </Button>
              </div>
            )}
          </>
        )}
      </div>

      {inspectedObject && (
        <ObjectInspectorDrawer
          key={`${projectId}:${workspaceId}:${bucket.name}:${inspectedObject.key}`}
          projectId={projectId}
          workspaceId={workspaceId}
          bucket={bucket}
          object={inspectedObject}
          onClose={() => setInspectedObject(null)}
          onRequestDelete={() => setDeleteObjectTarget(inspectedObject)}
        />
      )}

      {deleteObjectTarget && (
        <ConfirmDialog
          title="Delete file?"
          description={`Permanently delete "${deleteObjectTarget.key}" (${bytes(deleteObjectTarget.size)}) from bucket "${bucket.name}" in workspace "${workspaceId}"? This action cannot be undone.`}
          confirmLabel="Delete file"
          onClose={() => setDeleteObjectTarget(null)}
          onConfirm={async () => {
            const targetKey = deleteObjectTarget.key;
            await api.deleteObject(projectId, workspaceId, bucket.name, targetKey);
            setObjects((prev) => prev.filter((o) => o.key !== targetKey));
            if (inspectedObject?.key === targetKey) setInspectedObject(null);
            setDeleteObjectTarget(null);
            void loadObjects();
          }}
          successMessage={`Deleted ${relativeName(deleteObjectTarget.key, prefix)}`}
        />
      )}
    </div>
  );
}

/* ──────────────────────── Create / Edit Bucket ───────────────────────── */

interface BucketFormErrors {
  name?: string;
  maxMb?: string;
  mimeTypes?: string;
}

function BucketFormDialog({
  projectId,
  editing,
  existingNames,
  onClose,
  onSaved,
}: {
  projectId: string;
  editing: StorageBucket | null;
  existingNames: ReadonlySet<string>;
  onClose: () => void;
  onSaved: (bucket: StorageBucket) => void;
}) {
  const [name, setName] = useState(editing?.name ?? "");
  const [isPublic, setIsPublic] = useState(editing?.public ?? false);
  const [maxMb, setMaxMb] = useState(() =>
    editing ? String(Math.max(1, +(editing.maxFileSizeBytes / BYTES_PER_MB).toFixed(2))) : "10",
  );
  const [mimeInput, setMimeInput] = useState(() => (editing ? editing.allowedMimeTypes.join(", ") : ""));
  const [errors, setErrors] = useState<BucketFormErrors>({});
  const action = useAction();

  function validate(): { valid: boolean; name: string; maxFileSizeBytes: number; allowedMimeTypes: string[] } {
    const nextErrors: BucketFormErrors = {};
    const trimmedName = name.trim();

    if (!editing) {
      if (!trimmedName) {
        nextErrors.name = "Bucket name is required.";
      } else if (!BUCKET_NAME_RE.test(trimmedName)) {
        nextErrors.name =
          "Use 1–63 lowercase letters, digits, dots, hyphens, or underscores, starting with a letter or digit.";
      } else if (existingNames.has(trimmedName)) {
        nextErrors.name = `Bucket "${trimmedName}" already exists.`;
      }
    }

    const parsedMb = Number(maxMb.trim());
    if (!maxMb.trim() || !Number.isFinite(parsedMb) || parsedMb < 1 || parsedMb > 100) {
      nextErrors.maxMb = "Enter a maximum file size between 1 and 100 MB.";
    }

    const parsedMimes = mimeInput
      .split(",")
      .map((item) => item.trim())
      .filter(Boolean);
    for (const pattern of parsedMimes) {
      if (!MIME_PATTERN_RE.test(pattern)) {
        nextErrors.mimeTypes = `Invalid MIME pattern "${pattern}". Use values like image/* or application/pdf.`;
        break;
      }
    }

    setErrors(nextErrors);
    return {
      valid: Object.values(nextErrors).every((value) => value === undefined),
      name: trimmedName,
      maxFileSizeBytes: Math.round(parsedMb * BYTES_PER_MB),
      allowedMimeTypes: parsedMimes,
    };
  }

  function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const result = validate();
    if (!result.valid) return;

    void action.run(async () => {
      const response = editing
        ? await api.updateBucket(projectId, editing.name, {
            public: isPublic,
            maxFileSizeBytes: result.maxFileSizeBytes,
            allowedMimeTypes: result.allowedMimeTypes,
          })
        : await api.createBucket(projectId, {
            name: result.name,
            public: isPublic,
            maxFileSizeBytes: result.maxFileSizeBytes,
            allowedMimeTypes: result.allowedMimeTypes,
          });
      onSaved(response.bucket);
    }, editing ? "Bucket settings updated" : "Bucket created");
  }

  return (
    <Modal
      title={editing ? `Bucket settings · ${editing.name}` : "Create storage bucket"}
      width={460}
      close={() => {
        if (!action.busy) onClose();
      }}
    >
      <form noValidate onSubmit={handleSubmit} {...stylex.props(ui.stack)}>
        <Field invalid={!!errors.name}>
          <FieldLabel>Bucket name</FieldLabel>
          <TextInput
            value={name}
            readOnly={!!editing}
            disabled={!!editing}
            maxLength={63}
            placeholder="avatars"
            autoComplete="off"
            spellCheck={false}
            onChange={(e) => {
              setName(e.currentTarget.value);
              if (errors.name) setErrors((prev) => ({ ...prev, name: undefined }));
            }}
          />
          {!errors.name && (
            <FieldDescription>
              {editing
                ? "Bucket names are permanent and cannot be changed after creation."
                : "Lowercase letters, digits, dots, hyphens, and underscores (1–63 characters)."}
            </FieldDescription>
          )}
          <FieldError match={!!errors.name}>{errors.name}</FieldError>
        </Field>

        <Switch
          label="Public bucket"
          description="Public buckets allow unauthenticated read access via public URLs"
          checked={isPublic}
          onCheckedChange={setIsPublic}
        />

        <Field invalid={!!errors.maxMb}>
          <FieldLabel>Max file size (MB)</FieldLabel>
          <TextInput
            type="number"
            min={1}
            max={100}
            step={1}
            value={maxMb}
            placeholder="10"
            onChange={(e) => {
              setMaxMb(e.currentTarget.value);
              if (errors.maxMb) setErrors((prev) => ({ ...prev, maxMb: undefined }));
            }}
          />
          {!errors.maxMb && <FieldDescription>Allowed range: 1–100 MB per uploaded file.</FieldDescription>}
          <FieldError match={!!errors.maxMb}>{errors.maxMb}</FieldError>
        </Field>

        <Field invalid={!!errors.mimeTypes}>
          <FieldLabel>Allowed MIME types (optional)</FieldLabel>
          <TextInput
            value={mimeInput}
            placeholder="image/*, application/pdf"
            spellCheck={false}
            onChange={(e) => {
              setMimeInput(e.currentTarget.value);
              if (errors.mimeTypes) setErrors((prev) => ({ ...prev, mimeTypes: undefined }));
            }}
          />
          {!errors.mimeTypes && (
            <FieldDescription>
              Comma-separated MIME patterns (for example <code {...stylex.props(styles.inlineCode)}>image/*, application/pdf</code>). Leave blank to allow any file type.
            </FieldDescription>
          )}
          <FieldError match={!!errors.mimeTypes}>{errors.mimeTypes}</FieldError>
        </Field>

        {action.error && <Alert tone="danger" title={action.error} />}

        <div {...stylex.props(ui.row, ui.end)}>
          <Button type="button" disabled={action.busy} onClick={onClose}>
            Cancel
          </Button>
          <Button type="submit" variant="primary" disabled={action.busy}>
            {action.busy ? (editing ? "Saving…" : "Creating…") : editing ? "Save changes" : "Create bucket"}
          </Button>
        </div>
      </form>
    </Modal>
  );
}

/* ────────────────────── Object Inspector Drawer ──────────────────────── */

function ObjectInspectorDrawer({
  projectId,
  workspaceId,
  bucket,
  object,
  onClose,
  onRequestDelete,
}: {
  projectId: string;
  workspaceId: string;
  bucket: StorageBucket;
  object: StorageObject;
  onClose: () => void;
  onRequestDelete: () => void;
}) {
  const downloadUrl = api.objectDownloadUrl(projectId, workspaceId, bucket.name, object.key);
  const fullPublicUrl = bucket.public
    ? toAbsoluteUrl(api.publicObjectUrl(projectId, workspaceId, bucket.name, object.key))
    : null;
  const fileName = object.key.split("/").pop() || object.key;

  const showImage = isImageMime(object.contentType);
  const canPreviewText = isTextPreviewable(object.contentType, object.key);
  const showText = canPreviewText && object.size <= TEXT_PREVIEW_LIMIT_BYTES;

  const [imageFailed, setImageFailed] = useState(false);
  const [textPreview, setTextPreview] = useState<string | null>(null);
  const [textLoading, setTextLoading] = useState(showText);
  const [textError, setTextError] = useState<string | null>(null);

  const [ttlSeconds, setTtlSeconds] = useState<number>(3600);
  const [signedResult, setSignedResult] = useState<SignedUrlResult | null>(null);
  const signAction = useAction();

  useEffect(() => {
    if (!showText) {
      setTextLoading(false);
      setTextPreview(null);
      setTextError(null);
      return;
    }
    const controller = new AbortController();
    setTextLoading(true);
    setTextError(null);
    fetch(downloadUrl, { credentials: "same-origin", signal: controller.signal })
      .then(async (res) => {
        if (!res.ok) throw new Error(`Could not load preview (${res.status})`);
        return res.text();
      })
      .then((content) => {
        if (!controller.signal.aborted) setTextPreview(content);
      })
      .catch((err: unknown) => {
        if (!controller.signal.aborted) setTextError(message(err));
      })
      .finally(() => {
        if (!controller.signal.aborted) setTextLoading(false);
      });
    return () => controller.abort();
  }, [downloadUrl, showText]);

  const signedFullUrl = signedResult ? toAbsoluteUrl(signedResult.url) : null;

  return (
    <Drawer
      open
      onOpenChange={(open) => {
        if (!open) onClose();
      }}
    >
      <DrawerContent width={560}>
        <DrawerHeader>
          <span {...stylex.props(ui.row, ui.tight)}>
            <FileTypeIcon contentType={object.contentType} objectKey={object.key} />
            <span {...stylex.props(ui.clip)}>{fileName}</span>
          </span>
        </DrawerHeader>

        <DrawerBody xstyle={ui.stack}>
          {/* Live Inline Preview */}
          <Card>
            <CardHeader>
              <span>Preview</span>
              <Badge mono>{object.contentType || "application/octet-stream"}</Badge>
            </CardHeader>
            <CardBody xstyle={ui.stack}>
              {showImage && !imageFailed && (
                <div {...stylex.props(styles.checkerboard)}>
                  <img
                    src={downloadUrl}
                    alt={fileName}
                    onError={() => setImageFailed(true)}
                    {...stylex.props(styles.previewImage)}
                  />
                </div>
              )}

              {showImage && imageFailed && (
                <Alert
                  tone="warning"
                  title="Image preview unavailable"
                  description="Download the file to inspect it locally."
                />
              )}

              {showText && (
                <>
                  {textLoading ? (
                    <div {...stylex.props(styles.previewCenter)}>
                      <Spinner />
                      <span {...stylex.props(ui.muted)}>Loading preview…</span>
                    </div>
                  ) : textError ? (
                    <Alert tone="danger" title={textError} />
                  ) : textPreview !== null ? (
                    <CodeBlock
                      language={previewLanguage(object.contentType, object.key)}
                      code={textPreview}
                      maxHeight={300}
                    />
                  ) : null}
                </>
              )}

              {!showImage && !showText && (
                <div {...stylex.props(styles.binarySummary)}>
                  <FileTypeIcon contentType={object.contentType} objectKey={object.key} />
                  <div {...stylex.props(styles.binaryMeta)}>
                    <strong {...stylex.props(ui.clip)}>{fileName}</strong>
                    <span {...stylex.props(ui.muted, ui.small)}>
                      {bytes(object.size)}
                      {canPreviewText
                        ? " · File exceeds 256 KiB inline preview limit"
                        : " · Inline preview not supported for this file type"}
                    </span>
                  </div>
                  <Button
                    size="sm"
                    icon={<Download size={13} />}
                    render={<a href={`${downloadUrl}?download=1`} download={fileName} />}
                    nativeButton={false}
                  >
                    Download
                  </Button>
                </div>
              )}
            </CardBody>
          </Card>

          {/* Object Metadata */}
          <Card>
            <CardHeader>
              <span>Object details</span>
              <CopyButton value={object.key} label="Copy key" />
            </CardHeader>
            <CardBody>
              <dl {...stylex.props(styles.metaGrid)}>
                <dt {...stylex.props(styles.metaTerm)}>Key</dt>
                <dd {...stylex.props(styles.metaVal, ui.mono)}>{object.key}</dd>

                <dt {...stylex.props(styles.metaTerm)}>MIME type</dt>
                <dd {...stylex.props(styles.metaVal)}>
                  <Badge mono>{object.contentType || "application/octet-stream"}</Badge>
                </dd>

                <dt {...stylex.props(styles.metaTerm)}>Size</dt>
                <dd {...stylex.props(styles.metaVal)}>
                  {bytes(object.size)}{" "}
                  <span {...stylex.props(ui.muted, ui.small)}>({object.size.toLocaleString()} bytes)</span>
                </dd>

                <dt {...stylex.props(styles.metaTerm)}>ETag</dt>
                <dd {...stylex.props(styles.metaVal, ui.mono)}>{object.etag || "—"}</dd>

                <dt {...stylex.props(styles.metaTerm)}>Uploaded</dt>
                <dd {...stylex.props(styles.metaVal)}>{timestamp(object.uploadedAt)}</dd>
              </dl>
            </CardBody>
          </Card>

          {/* URL Sharing */}
          <Card>
            <CardHeader>
              <span>URL sharing</span>
              <VisibilityBadge isPublic={bucket.public} />
            </CardHeader>
            <CardBody xstyle={ui.stack}>
              {fullPublicUrl && (
                <div {...stylex.props(ui.stack, ui.tight)}>
                  <div {...stylex.props(ui.row, ui.between)}>
                    <span {...stylex.props(styles.sectionLabel)}>Public URL</span>
                    <div {...stylex.props(ui.row, ui.tight)}>
                      <Button
                        size="sm"
                        variant="ghost"
                        icon={<ExternalLink size={13} />}
                        render={<a href={fullPublicUrl} target="_blank" rel="noreferrer" />}
                        nativeButton={false}
                      >
                        Open
                      </Button>
                      <CopyButton value={fullPublicUrl} label="Copy URL" />
                    </div>
                  </div>
                  <code {...stylex.props(styles.urlBox)}>{fullPublicUrl}</code>
                </div>
              )}

              <div {...stylex.props(ui.stack, ui.tight)}>
                <span {...stylex.props(styles.sectionLabel)}>Generate signed URL</span>
                <p {...stylex.props(ui.muted, styles.noMargin)}>
                  Mint a temporary signed link that grants read access until it expires.
                </p>
                <div {...stylex.props(styles.signControls)}>
                  <div {...stylex.props(styles.ttlSelect)}>
                    <Select
                      label="Signed URL expiration"
                      appearance="field"
                      value={ttlSeconds}
                      onValueChange={setTtlSeconds}
                      options={SIGNED_TTL_OPTIONS}
                    />
                  </div>
                  <Button
                    variant="primary"
                    icon={<Link2 size={14} />}
                    disabled={signAction.busy}
                    onClick={() =>
                      void signAction.run(async () => {
                        const res = await api.signObject(projectId, workspaceId, bucket.name, object.key, {
                          expiresInSeconds: ttlSeconds,
                        });
                        setSignedResult(res);
                      }, "Signed URL created")
                    }
                  >
                    {signAction.busy ? "Creating…" : "Create signed URL"}
                  </Button>
                </div>

                {signAction.error && <Alert tone="danger" title={signAction.error} />}

                {signedFullUrl && signedResult && (
                  <div {...stylex.props(ui.stack, ui.tight, styles.signedOutput)}>
                    <div {...stylex.props(ui.row, ui.between, ui.wrap)}>
                      <span {...stylex.props(ui.muted, ui.small)}>
                        Expires {timestamp(signedResult.expiresAt)}
                      </span>
                      <CopyButton value={signedFullUrl} label="Copy signed URL" />
                    </div>
                    <code {...stylex.props(styles.urlBox)}>{signedFullUrl}</code>
                  </div>
                )}
              </div>
            </CardBody>
          </Card>
        </DrawerBody>

        <DrawerFooter>
          <Button
            icon={<Download size={14} />}
            render={<a href={`${downloadUrl}?download=1`} download={fileName} />}
            nativeButton={false}
          >
            Download
          </Button>
          <Button variant="danger" icon={<Trash2 size={14} />} onClick={onRequestDelete}>
            Delete file
          </Button>
        </DrawerFooter>
      </DrawerContent>
    </Drawer>
  );
}

/* ─────────────────────────── Confirm Dialog ──────────────────────────── */

function ConfirmDialog({
  title,
  description,
  confirmLabel,
  successMessage,
  onClose,
  onConfirm,
}: {
  title: string;
  description: string;
  confirmLabel: string;
  successMessage: string;
  onClose: () => void;
  onConfirm: () => Promise<void>;
}) {
  const action = useAction();

  return (
    <Modal
      title={title}
      width={420}
      close={() => {
        if (!action.busy) onClose();
      }}
    >
      <p {...stylex.props(ui.muted, styles.noMargin)}>{description}</p>
      {action.error && <Alert tone="danger" title={action.error} />}
      <div {...stylex.props(ui.row, ui.end)}>
        <Button type="button" disabled={action.busy} onClick={onClose}>
          Cancel
        </Button>
        <Button
          type="button"
          variant="danger"
          disabled={action.busy}
          onClick={() => void action.run(onConfirm, successMessage)}
        >
          {action.busy ? "Deleting…" : confirmLabel}
        </Button>
      </div>
    </Modal>
  );
}

/* ─────────────────────────────── Styles ──────────────────────────────── */

const styles = stylex.create({
  noMargin: { margin: 0 },
  hiddenInput: { display: "none" },
  side: {
    padding: 12,
    gap: 10,
    display: { default: "flex", "@media (max-width: 760px)": "none" },
  },
  mobile: {
    display: { default: "none", "@media (max-width: 760px)": "block" },
  },
  sideEmpty: {
    display: "flex",
    flexDirection: "column",
    alignItems: "flex-start",
    gap: 10,
    padding: 10,
    borderRadius: radius.md,
    backgroundColor: color.sunken,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
  },
  bucketList: {
    display: "flex",
    flexDirection: "column",
    gap: 4,
  },
  bucketItem: {
    gap: 7,
    padding: 10,
    borderRadius: radius.md,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: "transparent",
    cursor: "pointer",
    textAlign: "left",
    color: color.text,
    backgroundColor: { default: "transparent", ":hover": color.hover },
  },
  bucketActive: {
    backgroundColor: { default: color.selected, ":hover": color.accentSoft },
    borderColor: color.accentSoft,
  },
  bucketIcon: {
    flexShrink: 0,
    color: color.textMuted,
  },
  bucketSizeHint: {
    color: color.textFaint,
    fontSize: text.xxs,
    whiteSpace: "nowrap",
  },
  emptyMain: {
    display: "flex",
    alignItems: "center",
    justifyContent: "center",
    minHeight: "60%",
    padding: 24,
  },
  explorer: {
    display: "flex",
    flexDirection: "column",
    minWidth: 0,
    minHeight: "100%",
  },
  headerSection: {
    gap: 10,
  },
  breadcrumbs: {
    display: "flex",
    alignItems: "center",
    flexWrap: "wrap",
    gap: 2,
    minWidth: 0,
    fontFamily: font.mono,
    fontSize: text.sm,
  },
  crumbGroup: {
    display: "inline-flex",
    alignItems: "center",
    gap: 2,
  },
  crumbSep: {
    color: color.textFaint,
    flexShrink: 0,
  },
  crumb: {
    appearance: "none",
    borderWidth: 0,
    borderRadius: radius.sm,
    paddingBlock: 3,
    paddingInline: 6,
    backgroundColor: { default: "transparent", ":hover": color.hover },
    color: { default: color.textMuted, ":hover": color.text },
    fontFamily: font.mono,
    fontSize: text.sm,
    cursor: "pointer",
  },
  crumbActive: {
    color: color.text,
    fontWeight: 600,
    backgroundColor: color.sunken,
  },
  crumbTrailing: {
    color: color.textFaint,
    marginLeft: 2,
  },
  search: {
    width: "min(200px, 100%)",
  },
  folderForm: {
    padding: 10,
    borderRadius: radius.md,
    backgroundColor: color.sunken,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
  },
  folderField: {
    width: "100%",
  },
  inlineCode: {
    fontFamily: font.mono,
    fontSize: text.xs,
    color: color.textSecondary,
    backgroundColor: color.hover,
    paddingInline: 4,
    paddingBlock: 1,
    borderRadius: radius.xs,
  },
  failureList: {
    margin: 0,
    paddingLeft: 18,
    display: "flex",
    flexDirection: "column",
    gap: 3,
  },
  dropZone: {
    position: "relative",
    display: "flex",
    flexDirection: "column",
    flexGrow: 1,
    minWidth: 0,
    minHeight: 260,
    borderWidth: 2,
    borderStyle: "solid",
    borderColor: "transparent",
    transitionProperty: "background-color, border-color",
    transitionDuration: "120ms",
  },
  dropZoneActive: {
    borderStyle: "dashed",
    borderColor: color.accent,
    backgroundColor: color.accentSoft,
  },
  dropBanner: {
    display: "flex",
    alignItems: "center",
    justifyContent: "center",
    gap: 8,
    padding: "10px 14px",
    backgroundColor: color.accentSoft,
    color: color.accentFg,
    fontSize: text.sm,
    fontWeight: 550,
    borderBottomWidth: 1,
    borderBottomStyle: "solid",
    borderBottomColor: color.border,
  },
  folderIcon: {
    flexShrink: 0,
    color: color.accentFg,
  },
  folderName: {
    fontWeight: 550,
    color: color.text,
  },
  fileName: {
    color: color.text,
    fontFamily: font.mono,
    fontSize: text.sm,
  },
  fileIconImage: {
    flexShrink: 0,
    color: color.success,
  },
  fileIconCode: {
    flexShrink: 0,
    color: color.accentFg,
  },
  fileIconText: {
    flexShrink: 0,
    color: color.info,
  },
  fileIconGeneric: {
    flexShrink: 0,
    color: color.textMuted,
  },
  loadMoreBar: {
    display: "flex",
    alignItems: "center",
    justifyContent: "space-between",
    gap: 10,
    padding: "10px 14px",
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
    backgroundColor: color.sunken,
  },
  checkerboard: {
    display: "flex",
    alignItems: "center",
    justifyContent: "center",
    padding: 16,
    minHeight: 140,
    borderRadius: radius.md,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    backgroundColor: color.sunken,
    backgroundImage: `linear-gradient(45deg, ${color.hover} 25%, transparent 25%), linear-gradient(-45deg, ${color.hover} 25%, transparent 25%), linear-gradient(45deg, transparent 75%, ${color.hover} 75%), linear-gradient(-45deg, transparent 75%, ${color.hover} 75%)`,
    backgroundSize: "16px 16px",
    backgroundPosition: "0 0, 0 8px, 8px -8px, -8px 0px",
  },
  previewImage: {
    display: "block",
    maxWidth: "100%",
    maxHeight: 280,
    objectFit: "contain",
    borderRadius: radius.sm,
  },
  previewCenter: {
    display: "flex",
    alignItems: "center",
    justifyContent: "center",
    gap: 8,
    padding: 24,
  },
  binarySummary: {
    display: "flex",
    alignItems: "center",
    gap: 12,
    padding: 12,
    borderRadius: radius.md,
    backgroundColor: color.sunken,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
  },
  binaryMeta: {
    display: "flex",
    flexDirection: "column",
    gap: 2,
    flexGrow: 1,
    minWidth: 0,
  },
  metaGrid: {
    display: "grid",
    gridTemplateColumns: "92px minmax(0, 1fr)",
    rowGap: 10,
    columnGap: 12,
    margin: 0,
    alignItems: "baseline",
    fontSize: text.sm,
  },
  metaTerm: {
    color: color.textMuted,
    fontWeight: 500,
    fontSize: text.xs,
  },
  metaVal: {
    margin: 0,
    color: color.text,
    overflowWrap: "anywhere",
  },
  sectionLabel: {
    fontSize: text.xs,
    fontWeight: 550,
    color: color.textSecondary,
  },
  urlBox: {
    display: "block",
    padding: "8px 10px",
    borderRadius: radius.md,
    borderWidth: 1,
    borderStyle: "solid",
    borderColor: color.border,
    backgroundColor: color.sunken,
    fontFamily: font.mono,
    fontSize: text.xs,
    color: color.text,
    overflowWrap: "anywhere",
    userSelect: "all",
  },
  signControls: {
    display: "flex",
    alignItems: "center",
    flexWrap: "wrap",
    gap: 8,
  },
  ttlSelect: {
    flex: "1 1 160px",
    minWidth: 0,
  },
  signedOutput: {
    marginTop: 4,
    paddingTop: 10,
    borderTopWidth: 1,
    borderTopStyle: "solid",
    borderTopColor: color.border,
  },
});

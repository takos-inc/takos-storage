// src/drive-operations.ts
var DRIVE_PREFIX = "drive/";
var DELETION_MARKER = "takos-storage-deleting";
function exactContentEtag(value) {
  return typeof value === "string" && value.length <= 256 && /^"[\x21\x23-\x7e]+"$/u.test(value) ? value : null;
}
function isDriveDeletionTombstone(object) {
  return object.customMetadata?.[DELETION_MARKER] === "1";
}

class DriveOperationError extends Error {
  code;
  constructor(code, message, options) {
    super(message, options);
    this.code = code;
    this.name = "DriveOperationError";
  }
}
function driveKey(path) {
  return `${DRIVE_PREFIX}${path}`;
}
function requireDriveObject(object, path) {
  if (!object || isDriveDeletionTombstone(object)) {
    throw new DriveOperationError("not_found", `file not found: ${path}`);
  }
  return object;
}
async function headDriveObject(bucket, path) {
  return requireDriveObject(await bucket.head(driveKey(path)), path);
}
async function getDriveObject(bucket, path) {
  return requireDriveObject(await bucket.get(driveKey(path)), path);
}
async function deleteDriveObject(bucket, path, expectedEtag) {
  return deleteStoredObject(bucket, driveKey(path), expectedEtag);
}
async function deleteStoredObject(bucket, key, expectedEtag) {
  const tombstone = await bucket.put(key, crypto.randomUUID(), {
    httpMetadata: { contentType: "application/octet-stream" },
    customMetadata: { [DELETION_MARKER]: "1" },
    onlyIf: new Headers({ "if-match": expectedEtag })
  });
  if (!tombstone) {
    throw new DriveOperationError("revision_conflict", "object content changed before deletion");
  }
  await bucket.delete(key);
}
async function moveDriveObject(bucket, sourcePath, destinationPath, expectedSourceEtag, maximumBytes, replacement, options = {}) {
  const source = await getDriveObject(bucket, sourcePath);
  let sourceBodyConsumed = false;
  let copied;
  let contentType;
  try {
    if (source.size > maximumBytes) {
      throw new DriveOperationError("too_large", `file exceeds the ${maximumBytes}-byte move limit`);
    }
    if (!source.httpEtag) {
      throw new DriveOperationError("missing_etag", `source has no ETag: ${sourcePath}`);
    }
    if (source.httpEtag !== expectedSourceEtag) {
      throw new DriveOperationError("revision_conflict", `source changed before move: ${sourcePath}`);
    }
    contentType = source.httpMetadata?.contentType ?? "application/octet-stream";
    if (replacement) {
      const destination = await getDriveObject(bucket, destinationPath);
      try {
        if (destination.httpEtag !== replacement.expectedDestinationEtag) {
          throw new DriveOperationError("revision_conflict", `destination changed before move: ${destinationPath}`);
        }
      } finally {
        await destination.body.cancel();
      }
    }
    sourceBodyConsumed = true;
    copied = await bucket.put(driveKey(destinationPath), source.body, {
      httpMetadata: { ...source.httpMetadata, contentType },
      customMetadata: source.customMetadata,
      onlyIf: replacement ? new Headers({ "if-match": replacement.expectedDestinationEtag }) : { etagDoesNotMatch: "*" }
    });
  } finally {
    if (!sourceBodyConsumed) {
      await source.body.cancel().catch(() => {
        return;
      });
    }
  }
  if (!copied) {
    throw new DriveOperationError(replacement ? "revision_conflict" : "destination_exists", `destination already exists or changed: ${destinationPath}`);
  }
  if (!copied.httpEtag) {
    throw new DriveOperationError(replacement ? "move_incomplete" : "missing_etag", `destination copy has no ETag; inspect both paths before retrying: ${destinationPath}`);
  }
  try {
    await deleteDriveObject(bucket, sourcePath, source.httpEtag);
  } catch (error) {
    if (replacement || options.retainCopyOnFailure) {
      throw new DriveOperationError("move_incomplete", "destination was copied but source removal failed; inspect both paths before retrying", { cause: error });
    }
    if (error instanceof DriveOperationError && error.code === "revision_conflict") {
      await deleteDriveObject(bucket, destinationPath, copied.httpEtag).catch(() => {
        return;
      });
    }
    throw error;
  }
  return { size: source.size, contentType };
}

// src/storage-key.ts
var MAX_R2_OBJECT_KEY_BYTES = 1024;
var encoder = new TextEncoder;
function physicalObjectKeyFits(ownedPrefix, relativeKey) {
  return encoder.encode(ownedPrefix).byteLength + encoder.encode(relativeKey).byteLength <= MAX_R2_OBJECT_KEY_BYTES;
}

// src/drive-path.ts
function isValidDrivePath(path, options = {}) {
  if (path === "")
    return options.allowEmpty === true;
  const allowFolder = options.allowFolder ?? true;
  if (!physicalObjectKeyFits(DRIVE_PREFIX, path) || path.startsWith("/") || path.startsWith("\\") || path.includes("\\") || /[\u0000-\u001f\u007f]/u.test(path) || !allowFolder && path.endsWith("/")) {
    return false;
  }
  const segments = path.split("/");
  if (allowFolder && segments.at(-1) === "")
    segments.pop();
  return segments.length > 0 && segments.every((segment) => segment !== "" && segment !== "." && segment !== "..");
}

// src/http-body.ts
var MAX_STORED_OBJECT_BYTES = 50 * 1024 * 1024;
var streamLengths = new WeakMap;
var CONTENT_TYPE_PATTERN = /^[!#$%&'*+.^_`|~0-9A-Za-z-]+\/[!#$%&'*+.^_`|~0-9A-Za-z-]+(?:[ \t]*;[\x20-\x7e]*)?$/u;
function storedContentType(value) {
  const candidate = (value ?? "").trim();
  if (candidate.length === 0 || candidate.length > 255) {
    return "application/octet-stream";
  }
  return CONTENT_TYPE_PATTERN.test(candidate) ? candidate : "application/octet-stream";
}

class RequestBodyTooLargeError extends Error {
  constructor() {
    super(`request body exceeds ${MAX_STORED_OBJECT_BYTES} bytes`);
    this.name = "RequestBodyTooLargeError";
  }
}
async function boundedRequestBody(request, maximumBytes = MAX_STORED_OBJECT_BYTES, acceptsUnknownLength = false) {
  const rawLength = request.headers.get("content-length");
  let declaredLength;
  if (rawLength !== null) {
    if (!/^[0-9]+$/u.test(rawLength)) {
      return { ok: false, status: 400, error: "invalid_content_length" };
    }
    const declared = Number(rawLength);
    if (!Number.isSafeInteger(declared)) {
      return { ok: false, status: 400, error: "invalid_content_length" };
    }
    if (declared > maximumBytes) {
      return { ok: false, status: 413, error: "object_too_large" };
    }
    declaredLength = declared;
  }
  if (!request.body)
    return { ok: true, body: "", dispose: async () => {} };
  if (declaredLength === undefined && !acceptsUnknownLength) {
    return readBoundedBuffer(request.body, maximumBytes);
  }
  let received = 0;
  const limiter = new TransformStream({
    transform(chunk, controller) {
      received += chunk.byteLength;
      if (received > maximumBytes) {
        controller.error(new RequestBodyTooLargeError);
        return;
      }
      controller.enqueue(chunk);
    }
  });
  const limited = request.body.pipeThrough(limiter);
  const FixedLength = globalThis.FixedLengthStream;
  const body = FixedLength && declaredLength !== undefined ? limited.pipeThrough(new FixedLength(declaredLength)) : limited;
  if (declaredLength !== undefined)
    streamLengths.set(body, declaredLength);
  return {
    ok: true,
    body,
    async dispose() {
      if (body.locked)
        return;
      try {
        await body.cancel();
      } catch {}
    }
  };
}
async function readBoundedBuffer(body, maximumBytes) {
  const reader = body.getReader();
  const chunks = [];
  let received = 0;
  try {
    while (true) {
      const chunk = await reader.read();
      if (chunk.done)
        break;
      received += chunk.value.byteLength;
      if (received > maximumBytes) {
        await reader.cancel().catch(() => {
          return;
        });
        return { ok: false, status: 413, error: "object_too_large" };
      }
      chunks.push(chunk.value);
    }
  } finally {
    reader.releaseLock();
  }
  const bytes = new Uint8Array(received);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return { ok: true, body: bytes.buffer, dispose: async () => {} };
}

// src/drive-folder-operations.ts
var MAX_FOLDER_OBJECTS = 128;
var MAX_FOLDER_TOTAL_BYTES = 128 * 1024 * 1024;
var MAX_FOLDER_REQUEST_BYTES = 256 * 1024;

class FolderOperationError extends Error {
  code;
  status;
  constructor(code, status) {
    super(code);
    this.code = code;
    this.status = status;
    this.name = "FolderOperationError";
  }
}
function folderPath(path) {
  return typeof path === "string" && path.endsWith("/") && isValidDrivePath(path);
}
function parseFolderOperation(value) {
  if (!value || typeof value !== "object" || Array.isArray(value)) {
    throw new FolderOperationError("invalid_folder_operation", 400);
  }
  const input = value;
  if (input.operation !== "rename" && input.operation !== "delete" || !folderPath(input.source_path) || !Array.isArray(input.entries) || input.entries.length === 0) {
    throw new FolderOperationError("invalid_folder_operation", 400);
  }
  if (input.entries.length > MAX_FOLDER_OBJECTS) {
    throw new FolderOperationError("folder_too_large", 413);
  }
  if (input.operation === "rename" && (!folderPath(input.destination_path) || input.source_path.startsWith(input.destination_path) || input.destination_path.startsWith(input.source_path))) {
    throw new FolderOperationError("invalid_folder_destination", 400);
  }
  if (input.operation === "delete" && input.destination_path !== undefined) {
    throw new FolderOperationError("invalid_folder_destination", 400);
  }
  const paths = new Set;
  const entries = input.entries.map((entry) => {
    if (!entry || typeof entry !== "object" || Array.isArray(entry)) {
      throw new FolderOperationError("invalid_folder_snapshot", 400);
    }
    const { path, etag } = entry;
    if (typeof path !== "string" || !path.startsWith(input.source_path) || !isValidDrivePath(path) || !exactContentEtag(etag) || paths.has(path)) {
      throw new FolderOperationError("invalid_folder_snapshot", 400);
    }
    if (input.operation === "rename") {
      const destination = input.destination_path;
      if (!isValidDrivePath(destination + path.slice(input.source_path.length))) {
        throw new FolderOperationError("invalid_folder_destination", 400);
      }
    }
    paths.add(path);
    return { path, etag };
  });
  return {
    operation: input.operation,
    source_path: input.source_path,
    ...input.operation === "rename" ? { destination_path: input.destination_path } : {},
    entries
  };
}
async function folderMembers(bucket, prefix) {
  const objects = [];
  const cursors = new Set;
  let cursor;
  for (let page = 0;page <= MAX_FOLDER_OBJECTS; page++) {
    const listing = await bucket.list({
      prefix: DRIVE_PREFIX + prefix,
      limit: MAX_FOLDER_OBJECTS + 1,
      include: ["customMetadata"],
      ...cursor ? { cursor } : {}
    });
    for (const object of listing.objects) {
      if (!object.key.startsWith(DRIVE_PREFIX + prefix)) {
        throw new FolderOperationError("invalid_folder_listing", 409);
      }
      objects.push(object);
      if (objects.length > MAX_FOLDER_OBJECTS) {
        throw new FolderOperationError("folder_too_large", 413);
      }
    }
    if (!listing.truncated)
      return objects;
    if (!listing.cursor || listing.cursor.length > 4096 || cursors.has(listing.cursor)) {
      throw new FolderOperationError("incomplete_folder_listing", 409);
    }
    cursors.add(listing.cursor);
    cursor = listing.cursor;
  }
  throw new FolderOperationError("incomplete_folder_listing", 409);
}
async function performFolderOperation(bucket, input) {
  const observed = await folderMembers(bucket, input.source_path);
  const expected = new Map(input.entries.map((entry) => [DRIVE_PREFIX + entry.path, entry.etag]));
  const seen = new Set;
  let totalBytes = 0;
  for (const object of observed) {
    if (seen.has(object.key) || isDriveDeletionTombstone(object) || !object.httpEtag || expected.get(object.key) !== object.httpEtag) {
      throw new FolderOperationError("folder_snapshot_changed", 412);
    }
    seen.add(object.key);
    totalBytes += object.size;
    if (input.operation === "rename" && (!Number.isSafeInteger(object.size) || object.size < 0 || object.size > MAX_STORED_OBJECT_BYTES || totalBytes > MAX_FOLDER_TOTAL_BYTES)) {
      throw new FolderOperationError("folder_too_large", 413);
    }
  }
  if (seen.size !== expected.size) {
    throw new FolderOperationError("folder_snapshot_changed", 412);
  }
  if (input.operation === "rename") {
    const destination = input.destination_path;
    const listing = await bucket.list({
      prefix: DRIVE_PREFIX + destination,
      limit: 1
    });
    if (listing.objects.length || listing.truncated) {
      throw new FolderOperationError("folder_destination_exists", 409);
    }
    const file = await bucket.get(DRIVE_PREFIX + destination.slice(0, -1));
    if (file) {
      await file.body.cancel();
      throw new FolderOperationError("folder_destination_exists", 409);
    }
  }
  const ordered = [...input.entries].sort((a, b) => Number(a.path.endsWith("/")) - Number(b.path.endsWith("/")) || b.path.length - a.path.length || (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
  const completed = [];
  const incomplete = (remaining, failed_path) => ({
    ok: false,
    error: "folder_operation_incomplete",
    operation: input.operation,
    source_path: input.source_path,
    ...input.destination_path ? { destination_path: input.destination_path } : {},
    completed,
    remaining,
    ...failed_path ? { failed_path } : {},
    reconciliation_required: true
  });
  for (let index = 0;index < ordered.length; index++) {
    const entry = ordered[index];
    try {
      if (input.operation === "delete") {
        await deleteDriveObject(bucket, entry.path, entry.etag);
      } else {
        await moveDriveObject(bucket, entry.path, input.destination_path + entry.path.slice(input.source_path.length), entry.etag, MAX_STORED_OBJECT_BYTES, undefined, { retainCopyOnFailure: true });
      }
      completed.push(entry.path);
    } catch (cause) {
      return {
        ...incomplete(ordered.slice(index).map((item) => item.path), entry.path),
        failure: cause instanceof DriveOperationError ? cause.code : "storage_error"
      };
    }
  }
  try {
    const remaining = await folderMembers(bucket, input.source_path);
    if (remaining.length)
      return incomplete(remaining.map((object) => object.key.slice(DRIVE_PREFIX.length)));
  } catch {
    return { ...incomplete([]), outcome_uncertain: true };
  }
  return {
    ok: true,
    operation: input.operation,
    source_path: input.source_path,
    ...input.destination_path ? { destination_path: input.destination_path } : {},
    completed,
    remaining: []
  };
}

// src/console.ts
var CATALOGS = {
  en: {
    appName: "Takos Storage",
    signinRedirect: "Redirecting to sign-in…",
    authBroken: "Sign-in is not configured for this service.",
    authDenied: "You don't have access to this drive.",
    authDeniedBody: "Sign in with an authorized account or contact the workspace owner.",
    errBoot: "Couldn't check your session.",
    errBootBody: "Check your connection and try again.",
    signedInAs: "Signed in as {name}",
    logout: "Sign out",
    skipToContent: "Skip to content",
    searchPlaceholder: "Search in Drive",
    clearSearch: "Clear search",
    refresh: "Refresh",
    toggleTheme: "Toggle theme",
    switchLang: "Switch language to Japanese",
    breadcrumbLabel: "Breadcrumb",
    close: "Close",
    newButton: "New",
    actionUpload: "Upload files",
    actionNewFolder: "New folder",
    navLabel: "Drive navigation",
    navFiles: "My Drive",
    navRecent: "Recent",
    usage: "{count} files · {size}",
    usageOne: "1 file · {size}",
    usageTruncated: "More items are available. Load more to include them.",
    loadMore: "Load more",
    retry: "Retry",
    pendingTitle: "Finish interrupted deletions",
    pendingBody: "These deletions need cleanup before their paths can be reused.",
    cleanupAction: "Finish cleanup",
    cleanupReview: "Review cleanup",
    cleanupChecking: "Checking this deletion…",
    cleanupCheckFailed: "The deletion could not be checked. Close this dialog and review it again.",
    cleanupTitle: "Finish this deletion?",
    cleanupBody: "Finish cleanup for “{name}”? Only a pending deletion can be cleaned up. Review the refreshed list if its state has changed.",
    cleanupOperator: "This deletion needs operator review. No automatic cleanup is available.",
    cleanupDone: "Deletion cleanup finished.",
    cleanupChanged: "The deletion state changed. Review the refreshed list before another action.",
    cleanupUnknown: "Cleanup could not be confirmed. Review the refreshed list before another action. No automatic retry was sent.",
    cleanupResultTitle: "Review deletion cleanup",
    cleanupWorking: "Finishing the selected deletion…",
    home: "My Drive",
    headingRecent: "Recent",
    headingResults: "Search results",
    headingResultsCount: "Search results ({count})",
    viewLabel: "View",
    viewList: "List view",
    viewGrid: "Grid view",
    sortLabel: "Sort",
    colName: "Name",
    colSize: "Size",
    colUpdated: "Last modified",
    sortAsc: "ascending",
    sortDesc: "descending",
    sortBy: "{label}, sorted {dir}",
    sortAction: "Sort by {label}",
    folder: "Folder",
    folderCount: "{count} items",
    folderCountOne: "1 item",
    itemMenu: "More actions",
    itemMenuFor: "More actions for {name}",
    menuDownload: "Download",
    menuRename: "Rename",
    menuMove: "Move to folder…",
    menuDelete: "Delete",
    menuOpen: "Open",
    moveTitle: "Move to folder",
    moveItemPrompt: "Choose a destination for “{name}”.",
    moveFolderLabel: "Destination folder",
    moveCurrentSuffix: "{label} (current)",
    moveCustomOption: "Other folder path…",
    moveCustomLabel: "Folder path",
    moveCustomPlaceholder: "e.g. Documents/Archive",
    movePathRequired: "Enter a folder path.",
    movePathInvalid: "Enter a valid folder path.",
    moveSameFolder: "Already in this folder.",
    moveIntoSelf: "Can't move a folder into itself or a conflicting path.",
    moveConfirm: "Move",
    moveFolderBody: "Move {count} reviewed entries to the destination folder. Entries are copied and removed individually. A conflict can leave both copies; review the results before another attempt.",
    renameTitle: "Rename",
    renameLabel: "New name",
    newFolderTitle: "New folder",
    newFolderLabel: "Folder name",
    nameRequired: "Enter a name.",
    nameInvalid: `Names can't contain "/".`,
    nameInvalidPath: `Names can't be "." or ".." or contain "/" or "\\".`,
    folderCreated: "Folder created.",
    itemRenamed: "Renamed.",
    itemMoved: "Moved.",
    itemDeleted: "Deleted.",
    selectAll: "Select all items",
    deselectAll: "Deselect all items",
    selectItem: "Select {name}",
    bulkRegionLabel: "Bulk actions",
    bulkSelected: "{count} selected",
    bulkClear: "Clear",
    bulkMove: "Move",
    bulkDelete: "Delete",
    bulkMovePrompt: "Choose a destination for {count} selected items.",
    bulkMoveNote: "Move {count} reviewed entries to the destination folder. Items are moved individually with revision checks; partial results require review.",
    bulkMoveCollision: "Two or more selected items have the same name and would collide in the destination folder.",
    bulkDeleteBody: "Delete {count} selected items ({entries} reviewed entries) forever? This can’t be undone. Items are removed individually; conflicts can leave partial results that require review.",
    bulkWorkingMove: "Moving {done} / {total}…",
    bulkWorkingDelete: "Deleting {done} / {total}…",
    bulkMoved: "Moved {count} items.",
    bulkMovedOne: "Moved 1 item.",
    bulkDeleted: "Deleted {count} items.",
    bulkDeletedOne: "Deleted 1 item.",
    bulkResultTitle: "Review batch operation",
    bulkIncomplete: "Some items could not be updated. Review the refreshed list before trying again; no automatic retry was sent.",
    bulkUnknown: "The batch result could not be confirmed. Review the refreshed list before trying again; no automatic retry was sent.",
    shortcutsTitle: "Keyboard shortcuts",
    shortcutSearch: "Focus search",
    shortcutNewFolder: "New folder",
    shortcutUpload: "Upload files",
    shortcutSelectAll: "Select all visible items",
    shortcutNav: "Navigate items or preview files",
    shortcutUp: "Go to parent folder",
    shortcutEsc: "Close menu, preview, or clear selection",
    shortcutHelp: "Show keyboard shortcuts",
    save: "OK",
    cancel: "Cancel",
    deleteTitle: "Delete forever?",
    deleteBody: "“{name}” will be deleted forever. This can’t be undone.",
    deleteFolderBody: "Delete the {count} reviewed entries in “{name}” forever? This cannot be undone. Entries are removed individually; a conflict can leave partial results that must be reviewed.",
    deleteConfirm: "Delete",
    renameFolderBody: "Move {count} reviewed entries to the new name. Entries are copied and removed individually. A conflict can leave both copies; review the results before another attempt.",
    loading: "Loading…",
    emptyTitle: "Your drive is empty",
    emptyBody: "Drop files here or use “New” to upload.",
    emptyFolderTitle: "This folder is empty",
    emptyFolderBody: "Drop files here or use “New” to add items.",
    emptyRecentTitle: "No recent files",
    emptyRecentBody: "Files you upload will appear here.",
    emptySearchTitle: "No matching files",
    emptySearchBody: "Try a different search term.",
    searchTruncated: "Searching loaded items only. Load more to search the rest of your drive.",
    errLoad: "Couldn't load your files.",
    errLoadBody: "Check your connection and try again.",
    errUpload: "Upload failed: {name}",
    errTooLarge: "{name} is too large to upload.",
    errAction: "The operation failed.",
    errConflict: "The file revision or destination no longer matches this action. Review the refreshed list before trying again.",
    errRevision: "The file revision is unavailable. Refresh the list before trying again.",
    folderUnavailable: "Refresh a complete list before this action. Folder actions support up to {count} entries; rename supports at most {size} in total.",
    folderWorking: "Updating the reviewed folder entries…",
    folderDone: "{count} reviewed entries completed.",
    folderResultTitle: "Review the folder operation",
    folderIncomplete: "The operation stopped before completion. Some entries may have moved or been deleted. Review both paths in the refreshed list before another attempt.",
    folderUnknown: "The result could not be confirmed. Review both paths in the refreshed list before another attempt; no automatic retry was sent.",
    folderCompleted: "Confirmed entries: {count}",
    folderRemaining: "Unprocessed or uncertain entries:",
    folderDismiss: "Close and review files",
    upTrayTitle: "Uploads",
    upProgress: "{done} / {total}",
    upProgressFailed: "{done} / {total} · {failed} failed",
    upUploading: "Uploading…",
    upDone: "Done",
    upFailed: "Failed",
    upConflict: "Already exists",
    upTooLarge: "Too large",
    upRetry: "Retry",
    upRetryFor: "Retry uploading {name}",
    previewNone: "No preview available.",
    previewTooBig: "Too large to preview.",
    previewReadFailed: "Couldn't load the preview.",
    previewRetry: "Retry",
    previewPrev: "Previous file",
    previewNext: "Next file",
    previewTextLabel: "File contents: {name}",
    previewMediaLabel: "Media playback: {name}",
    download: "Download",
    dropHint: "Drop files to upload",
    justNow: "just now",
    minAgo: "{n}m ago",
    hourAgo: "{n}h ago",
    dayAgo: "{n}d ago"
  },
  ja: {
    appName: "Takos Storage",
    signinRedirect: "サインインへ移動しています…",
    authBroken: "このサービスのサインインが設定されていません。",
    authDenied: "このドライブへのアクセス権がありません。",
    authDeniedBody: "権限のあるアカウントでサインインし直すか、ワークスペースの管理者にお問い合わせください。",
    errBoot: "サインイン状態を確認できませんでした。",
    errBootBody: "接続を確認してもう一度お試しください。",
    signedInAs: "{name} としてサインイン中",
    logout: "ログアウト",
    skipToContent: "本文へ移動",
    searchPlaceholder: "ドライブ内を検索",
    clearSearch: "検索をクリア",
    refresh: "更新",
    toggleTheme: "テーマを切り替え",
    switchLang: "英語に切り替え",
    breadcrumbLabel: "パンくずリスト",
    close: "閉じる",
    newButton: "新規",
    actionUpload: "ファイルをアップロード",
    actionNewFolder: "新しいフォルダ",
    navLabel: "ドライブのナビゲーション",
    navFiles: "マイドライブ",
    navRecent: "最近",
    usage: "{count} 個のファイル · {size}",
    usageOne: "1 個のファイル · {size}",
    usageTruncated: "続きの項目があります。「さらに読み込む」で表示できます。",
    loadMore: "さらに読み込む",
    retry: "再試行",
    pendingTitle: "削除の後処理",
    pendingBody: "同じパスを再び使うには、残っている削除の後処理を完了してください。",
    cleanupAction: "後処理を完了",
    cleanupReview: "後処理を確認",
    cleanupChecking: "削除の状態を確認しています…",
    cleanupCheckFailed: "削除の状態を確認できませんでした。この画面を閉じて、もう一度確認してください。",
    cleanupTitle: "削除の後処理を完了しますか？",
    cleanupBody: "「{name}」の後処理を完了しますか？ 削除途中の項目だけが対象です。状態が変わっている場合は、更新された一覧を確認してください。",
    cleanupOperator: "この削除は管理者による確認が必要です。自動では後処理できません。",
    cleanupDone: "削除の後処理が完了しました。",
    cleanupChanged: "削除の状態が変わりました。更新された一覧を確認してください。",
    cleanupUnknown: "後処理の結果を確認できませんでした。更新された一覧を確認してください。自動再送はしていません。",
    cleanupResultTitle: "削除の後処理を確認",
    cleanupWorking: "選択した削除の後処理をしています…",
    home: "マイドライブ",
    headingRecent: "最近",
    headingResults: "検索結果",
    headingResultsCount: "検索結果（{count}件）",
    viewLabel: "表示形式",
    viewList: "リスト表示",
    viewGrid: "ギャラリー表示",
    sortLabel: "並び替え",
    colName: "名前",
    colSize: "サイズ",
    colUpdated: "最終更新",
    sortAsc: "昇順",
    sortDesc: "降順",
    sortBy: "{label}（{dir}で並び替え中）",
    sortAction: "{label}で並び替え",
    folder: "フォルダ",
    folderCount: "{count} 件",
    folderCountOne: "1 件",
    itemMenu: "その他の操作",
    itemMenuFor: "「{name}」のその他の操作",
    menuDownload: "ダウンロード",
    menuRename: "名前を変更",
    menuMove: "フォルダへ移動…",
    menuDelete: "削除",
    menuOpen: "開く",
    moveTitle: "フォルダへ移動",
    moveItemPrompt: "「{name}」の移動先を選んでください。",
    moveFolderLabel: "移動先フォルダ",
    moveCurrentSuffix: "{label}（現在）",
    moveCustomOption: "その他のフォルダパス…",
    moveCustomLabel: "フォルダパス",
    moveCustomPlaceholder: "例: Documents/Archive",
    movePathRequired: "フォルダパスを入力してください。",
    movePathInvalid: "有効なフォルダパスを入力してください。",
    moveSameFolder: "すでにこのフォルダにあります。",
    moveIntoSelf: "フォルダを自分自身や競合するパスへ移動できません。",
    moveConfirm: "移動",
    moveFolderBody: "確認済み {count} 件を移動先フォルダへ移動します。1件ずつコピー・削除するため、競合すると両方に残ることがあります。結果を確認してから次の操作をしてください。",
    renameTitle: "名前を変更",
    renameLabel: "新しい名前",
    newFolderTitle: "新しいフォルダ",
    newFolderLabel: "フォルダ名",
    nameRequired: "名前を入力してください。",
    nameInvalid: "名前に「/」は使えません。",
    nameInvalidPath: "名前に「/」「\\」は使えず、「.」「..」も指定できません。",
    folderCreated: "フォルダを作成しました。",
    itemRenamed: "名前を変更しました。",
    itemMoved: "移動しました。",
    itemDeleted: "削除しました。",
    selectAll: "すべての項目を選択",
    deselectAll: "すべての選択を解除",
    selectItem: "「{name}」を選択",
    bulkRegionLabel: "一括操作",
    bulkSelected: "{count}件を選択中",
    bulkClear: "選択解除",
    bulkMove: "移動",
    bulkDelete: "削除",
    bulkMovePrompt: "選択した {count} 件の移動先を選んでください。",
    bulkMoveNote: "確認済み {count} 件を移動先フォルダへ移動します。1件ずつ版を確認しながら移動するため、競合すると途中までの結果が残り、確認が必要です。",
    bulkMoveCollision: "同じ名前の項目が複数選択されているため、同じ移動先フォルダへ移動できません。",
    bulkDeleteBody: "選択した {count} 件（確認済み {entries} 件）を完全に削除しますか？ 元に戻せません。1件ずつ削除するため、競合すると途中までの結果が残り、確認が必要です。",
    bulkWorkingMove: "移動中 {done} / {total}…",
    bulkWorkingDelete: "削除中 {done} / {total}…",
    bulkMoved: "{count}件を移動しました。",
    bulkMovedOne: "1件を移動しました。",
    bulkDeleted: "{count}件を削除しました。",
    bulkDeletedOne: "1件を削除しました。",
    bulkResultTitle: "一括操作の結果を確認",
    bulkIncomplete: "一部の項目を更新できませんでした。更新された一覧を確認してからやり直してください。自動再送はしていません。",
    bulkUnknown: "一括操作の結果を確認できませんでした。更新された一覧を確認してからやり直してください。自動再送はしていません。",
    shortcutsTitle: "キーボードショートカット",
    shortcutSearch: "検索欄にフォーカス",
    shortcutNewFolder: "新しいフォルダを作成",
    shortcutUpload: "ファイルをアップロード",
    shortcutSelectAll: "表示中の項目をすべて選択",
    shortcutNav: "一覧の移動・プレビューの前/次",
    shortcutUp: "親フォルダへ移動",
    shortcutEsc: "メニュー・プレビューを閉じる / 選択解除",
    shortcutHelp: "ショートカット一覧を表示",
    save: "OK",
    cancel: "キャンセル",
    deleteTitle: "完全に削除しますか？",
    deleteBody: "「{name}」を完全に削除します。この操作は元に戻せません。",
    deleteFolderBody: "「{name}」の確認済み {count} 件を完全に削除しますか？ 元に戻せません。1件ずつ削除するため、競合すると途中までの結果が残り、確認が必要です。",
    deleteConfirm: "削除",
    renameFolderBody: "確認済み {count} 件を新しい名前へ移動します。1件ずつコピー・削除するため、競合すると両方に残ることがあります。結果を確認してから次の操作をしてください。",
    loading: "読み込み中…",
    emptyTitle: "ドライブはまだ空です",
    emptyBody: "ここにファイルをドロップするか、「新規」からアップロードしてください。",
    emptyFolderTitle: "このフォルダは空です",
    emptyFolderBody: "ここにファイルをドロップするか、「新規」から追加してください。",
    emptyRecentTitle: "最近のファイルはありません",
    emptyRecentBody: "アップロードしたファイルがここに表示されます。",
    emptySearchTitle: "一致するファイルはありません",
    emptySearchBody: "別のキーワードで検索してください。",
    searchTruncated: "読み込み済みの項目のみを検索しています。残りを検索するには「さらに読み込む」を押してください。",
    errLoad: "ファイルを読み込めませんでした。",
    errLoadBody: "接続を確認してもう一度お試しください。",
    errUpload: "アップロードに失敗: {name}",
    errTooLarge: "「{name}」はサイズが大きすぎるためアップロードできません。",
    errAction: "操作に失敗しました。",
    errConflict: "ファイルの版または保存先の条件が一致しません。更新された一覧を確認してやり直してください。",
    errRevision: "ファイルの版を確認できません。一覧を更新してやり直してください。",
    folderUnavailable: "完全な一覧を更新してから操作してください。フォルダ操作は {count} 件まで、名前変更は合計 {size} までです。",
    folderWorking: "確認済みのフォルダ内容を処理しています…",
    folderDone: "確認済み {count} 件の処理が完了しました。",
    folderResultTitle: "フォルダ操作の結果を確認",
    folderIncomplete: "操作は途中で停止しました。移動・削除が済んだ項目もあります。更新された一覧で両方のパスを確認してから次の操作をしてください。",
    folderUnknown: "結果を確認できませんでした。更新された一覧で両方のパスを確認してください。自動再送はしていません。",
    folderCompleted: "完了を確認した項目: {count} 件",
    folderRemaining: "未処理または結果未確定の項目:",
    folderDismiss: "閉じてファイルを確認",
    upTrayTitle: "アップロード",
    upProgress: "{done} / {total}",
    upProgressFailed: "{done} / {total} · {failed}件失敗",
    upUploading: "アップロード中…",
    upDone: "完了",
    upFailed: "失敗",
    upConflict: "同名あり",
    upTooLarge: "サイズ超過",
    upRetry: "再試行",
    upRetryFor: "「{name}」のアップロードを再試行",
    previewNone: "プレビューできない形式です。",
    previewTooBig: "サイズが大きいためプレビューできません。",
    previewReadFailed: "プレビューを読み込めませんでした。",
    previewRetry: "再試行",
    previewPrev: "前のファイル",
    previewNext: "次のファイル",
    previewTextLabel: "ファイルの内容: {name}",
    previewMediaLabel: "メディア再生: {name}",
    download: "ダウンロード",
    dropHint: "ドロップしてアップロード",
    justNow: "たった今",
    minAgo: "{n}分前",
    hourAgo: "{n}時間前",
    dayAgo: "{n}日前"
  }
};
function svg(paths, size = 20) {
  return `<svg viewBox="0 0 24 24" width="${size}" height="${size}" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${paths}</svg>`;
}
var ICON_PLUS = '<path d="M12 5v14"/><path d="M5 12h14"/>';
var ICON_SEARCH = '<circle cx="11" cy="11" r="7"/><path d="m21 21-4.3-4.3"/>';
var ICON_LIST = '<path d="M8 6h13"/><path d="M8 12h13"/><path d="M8 18h13"/><path d="M3 6h.01"/><path d="M3 12h.01"/><path d="M3 18h.01"/>';
var ICON_GRID = '<rect x="3" y="3" width="7" height="7" rx="1"/><rect x="14" y="3" width="7" height="7" rx="1"/><rect x="3" y="14" width="7" height="7" rx="1"/><rect x="14" y="14" width="7" height="7" rx="1"/>';
var ICON_SUN = '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>';
var ICON_MOON = '<path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/>';
var ICON_FOLDER = '<path d="M4 20h16a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9a2 2 0 0 1-1.7-.9L9.2 3.9A2 2 0 0 0 7.5 3H4a2 2 0 0 0-2 2v13c0 1.1.9 2 2 2Z"/>';
var ICON_FILE = '<path d="M14 3v4a1 1 0 0 0 1 1h4"/><path d="M17 21H7a2 2 0 0 1-2-2V5a2 2 0 0 1 2-2h7l5 5v11a2 2 0 0 1-2 2z"/>';
var ICON_UPLOAD = '<path d="M12 3v12"/><path d="m7 8 5-5 5 5"/><path d="M5 21h14"/>';
var ICON_CLOCK = '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 3"/>';
var ICON_HDD = '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M3 14h18"/><path d="M7 18h.01"/>';
var ICON_REFRESH = '<path d="M21 12a9 9 0 1 1-2.64-6.36"/><path d="M21 3v6h-6"/>';
var ICON_MOVE = '<path d="M4 20h16a2 2 0 0 0 2-2V8a2 2 0 0 0-2-2h-7.9a2 2 0 0 1-1.7-.9L9.2 3.9A2 2 0 0 0 7.5 3H4a2 2 0 0 0-2 2v13c0 1.1.9 2 2 2Z"/><path d="m12 10 3 3-3 3"/><path d="M9 13h6"/>';
var ICON_X = '<path d="M18 6 6 18"/><path d="m6 6 12 12"/>';
var ICON_CHEVRON_LEFT = '<path d="m15 18-6-6 6-6"/>';
var ICON_CHEVRON_RIGHT = '<path d="m9 18 6-6-6-6"/>';
var ICON_LOCK = '<rect x="3" y="11" width="18" height="11" rx="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/>';
var ICON_HELP = '<circle cx="12" cy="12" r="9"/><path d="M9.5 9a2.5 2.5 0 0 1 4.8.9c0 1.6-2.3 2-2.3 3.1"/><path d="M12 17h.01"/>';
var ICON_CHECK = '<path d="M5 12.5 9.5 17 19 7.5"/>';
var ICON_MINUS = '<path d="M6 12h12"/>';
function storageConsoleHtml() {
  return `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Takos Storage</title>
<link rel="icon" href="/icons/takos-storage.svg" type="image/svg+xml">
<link rel="manifest" href="/manifest.webmanifest">
<link rel="apple-touch-icon" sizes="180x180" href="/apple-touch-icon.png">
<meta name="theme-color" content="#f6f8fc" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#0f1115" media="(prefers-color-scheme: dark)">
<script>
  // Apply the shared suite theme before paint (no flash).
  (function () {
    try {
      var s = localStorage.getItem("takos-theme");
      var dark = s ? s === "dark"
        : (window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches);
      document.documentElement.dataset.theme = dark ? "dark" : "light";
    } catch (e) { document.documentElement.dataset.theme = "light"; }
  })();
</script>
<style>
  :root {
    color-scheme: light;
    --bg: #f6f8fc;
    --panel: #ffffff;
    --text: #1f1f1f;
    --text-soft: #5f6368;
    --text-faint: #6c7075;
    --line: #e3e7ee;
    --hover: #eef1f6;
    --active-pill: #dbe9fb;
    --active-text: #0b57d0;
    --accent: #7c3aed;
    --focus: #7c3aed;
    --warn: #9a5200;
    --ok: #15803d;
    --danger: #b91c1c;
    --shadow: 0 1px 2px rgba(60,64,67,.14), 0 1px 6px rgba(60,64,67,.12);
    --shadow-lg: 0 4px 8px rgba(60,64,67,.18), 0 8px 24px rgba(60,64,67,.14);
  }
  [data-theme="dark"] {
    color-scheme: dark;
    --bg: #0f1115;
    --panel: #161a22;
    --text: #e5e7eb;
    --text-soft: #9ca3af;
    --text-faint: #8e96a3;
    --line: #262b36;
    --hover: #20262f;
    --active-pill: rgba(139,92,246,.24);
    --active-text: #c4b5fd;
    --accent: #a78bfa;
    --warn: #fbbf24;
    --ok: #4ade80;
    --danger: #f87171;
    --shadow: 0 1px 2px rgba(0,0,0,.5), 0 1px 6px rgba(0,0,0,.4);
    --shadow-lg: 0 4px 12px rgba(0,0,0,.55), 0 10px 28px rgba(0,0,0,.45);
  }
  * { box-sizing: border-box; }
  [hidden] { display: none !important; }
  html, body { height: 100%; }
  body {
    margin: 0; font-family: system-ui, -apple-system, "Segoe UI", Roboto, "Hiragino Sans", "Noto Sans JP", sans-serif;
    background: var(--bg); color: var(--text);
    display: flex; flex-direction: column;
  }
  a { color: inherit; }
  button { font: inherit; color: inherit; }
  :is(a, button, input, select, pre, .row-link):focus-visible { outline: 2px solid var(--focus); outline-offset: 1px; }
  button:disabled { opacity: .45; cursor: not-allowed; }
  button:disabled:hover { background: transparent; filter: none; }
  .sr-only {
    position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px;
    overflow: hidden; clip: rect(0, 0, 0, 0); white-space: nowrap; border: 0;
  }
  .skip-link {
    position: fixed; top: 8px; left: 8px; z-index: 90;
    padding: 8px 14px; border-radius: 8px; border: 2px solid var(--focus);
    background: var(--panel); color: var(--text); font-size: 13px; font-weight: 600;
    text-decoration: none; transform: translateY(-200%);
  }
  .skip-link:focus-visible { transform: translateY(0); }

  /* ---- Boot splash (auth redirect / hard errors) ---- */
  .splash { flex: 1; display: flex; align-items: center; justify-content: center; padding: 24px; }
  .splash-card {
    display: flex; flex-direction: column; align-items: center; gap: 10px;
    max-width: 360px; color: var(--text); font-size: 15px; font-weight: 500; text-align: center;
  }
  .splash-card h1, .splash-card p { margin: 0; }
  .splash-card h1 { font-size: 16px; font-weight: 600; }
  .splash-card .splash-body { font-size: 13.5px; font-weight: 400; color: var(--text-soft); line-height: 1.5; }
  .splash-actions { display: flex; align-items: center; justify-content: center; gap: 8px; margin-top: 6px; flex-wrap: wrap; }
  .splash-actions .btn:not(.primary) { border: 1px solid var(--line); }

  /* ---- App chrome ---- */
  .mark {
    width: 30px; height: 30px; border-radius: 8px; flex-shrink: 0;
    background: linear-gradient(135deg, #7c3aed, #a78bfa);
    display: inline-flex; align-items: center; justify-content: center; color: #fff;
  }
  header.app {
    display: flex; align-items: center; gap: 16px;
    padding: 10px 20px; flex-shrink: 0;
  }
  .brand { display: flex; align-items: center; gap: 10px; font-size: 19px; text-decoration: none; flex-shrink: 0; }
  .brand b { font-weight: 600; }
  .search { position: relative; flex: 1; max-width: 720px; min-width: 0; }
  .search .search-icon { position: absolute; left: 16px; top: 50%; transform: translateY(-50%); color: var(--text-soft); pointer-events: none; display: inline-flex; }
  .search input {
    width: 100%; padding: 11px 40px 11px 46px; font-size: 15px; color: var(--text);
    border: none; border-radius: 999px; outline: none; background: #e9eef6;
  }
  .search input::-webkit-search-cancel-button { -webkit-appearance: none; appearance: none; }
  [data-theme="dark"] .search input { background: #20262f; }
  .search input::placeholder { color: var(--text-soft); }
  .search input:focus { background: var(--panel); box-shadow: var(--shadow); }
  .search-clear {
    position: absolute; right: 6px; top: 50%; transform: translateY(-50%);
    width: 32px; height: 32px; border: none; border-radius: 50%;
    background: transparent; color: var(--text-soft); cursor: pointer;
    display: inline-flex; align-items: center; justify-content: center;
  }
  .search-clear:hover { background: var(--hover); color: var(--text); }
  .header-actions { margin-left: auto; display: flex; align-items: center; gap: 8px; flex-shrink: 0; }
  .user-chip {
    display: inline-flex; align-items: center; gap: 8px; max-width: 260px;
    font-size: 13px; color: var(--text-soft); white-space: nowrap;
  }
  .user-chip .user-name { overflow: hidden; text-overflow: ellipsis; }
  .avatar {
    width: 30px; height: 30px; border-radius: 50%; flex-shrink: 0;
    background: var(--active-pill); color: var(--active-text);
    display: inline-flex; align-items: center; justify-content: center;
    font-size: 13px; font-weight: 600;
  }
  .icon-btn {
    display: inline-flex; align-items: center; justify-content: center;
    width: 40px; height: 40px; border-radius: 50%; border: none;
    background: transparent; color: var(--text-soft); cursor: pointer;
  }
  .icon-btn:hover { background: var(--hover); color: var(--text); }
  .icon-btn.spinning svg { animation: spin .8s linear infinite; }
  .tray-close { width: 36px; height: 36px; }
  .tray-close:focus-visible { outline-offset: -2px; }
  .lang-btn {
    display: inline-flex; align-items: center; justify-content: center;
    min-width: 40px; height: 36px; padding: 0 10px;
    border: 1px solid var(--line); border-radius: 999px;
    background: transparent; color: var(--text-soft); cursor: pointer;
    font-size: 12px; font-weight: 600; letter-spacing: .04em;
  }
  .lang-btn:hover { background: var(--hover); color: var(--text); }
  .text-btn {
    border: none; background: transparent; color: var(--active-text);
    font-size: 13px; cursor: pointer; padding: 6px 10px; border-radius: 8px; white-space: nowrap;
  }
  .text-btn:hover { background: var(--hover); }

  .layout { display: flex; flex: 1; min-height: 0; }
  aside {
    width: 244px; flex-shrink: 0; padding: 4px 12px 16px 16px;
    display: flex; flex-direction: column; gap: 4px; overflow-y: auto;
  }
  .new-btn {
    display: inline-flex; align-items: center; gap: 12px; align-self: flex-start;
    margin: 4px 0 14px; padding: 0 22px 0 16px; height: 54px;
    border: none; border-radius: 16px; cursor: pointer;
    background: var(--panel); color: var(--text); font-size: 15px; font-weight: 500;
    box-shadow: var(--shadow);
  }
  .new-btn:hover { box-shadow: var(--shadow-lg); }
  .nav-item {
    display: flex; align-items: center; gap: 14px; width: 100%;
    padding: 8px 16px; border: none; border-radius: 999px; cursor: pointer;
    background: transparent; font-size: 14px; text-align: left; color: var(--text);
  }
  .nav-item:hover { background: var(--hover); }
  .nav-item[aria-pressed="true"] { background: var(--active-pill); color: var(--active-text); font-weight: 600; }
  .nav-icon { display: inline-flex; color: var(--text-soft); }
  .nav-item[aria-pressed="true"] .nav-icon { color: var(--active-text); }
  .usage { margin-top: auto; padding: 14px 16px 0; font-size: 12px; color: var(--text-soft); display: flex; flex-direction: column; gap: 4px; }
  .usage .usage-line { display: flex; align-items: center; gap: 8px; }
  .usage .warn, .mobile-usage .warn { color: var(--warn); }

  .mobile-nav {
    display: none; align-items: center; gap: 6px; padding: 0 12px 8px;
    flex-wrap: wrap; flex-shrink: 0;
  }
  .mobile-nav .nav-item { width: auto; padding: 7px 14px; min-height: 40px; font-size: 13.5px; }
  .mobile-usage {
    margin-left: auto; font-size: 12px; color: var(--text-soft);
    display: inline-flex; align-items: center; gap: 6px;
  }

  main {
    flex: 1; min-width: 0; margin: 0 16px 16px 4px; padding: 8px 8px 24px;
    background: var(--panel); border-radius: 16px; overflow-y: auto; position: relative;
  }
  .main-head {
    display: flex; align-items: center; gap: 8px;
    padding: 10px 16px 6px; position: sticky; top: 0; background: var(--panel);
    border-radius: 16px 16px 0 0; z-index: 5; min-height: 56px;
  }
  .main-head-actions { display: inline-flex; align-items: center; gap: 6px; flex-shrink: 0; }
  .pending-deletions { padding: 16px; margin-bottom: 16px; border: 1px solid var(--line); border-radius: 12px; }
  .pending-deletions h2 { font-size: 16px; margin: 0 0 8px; }
  .pending-deletions p { margin: 0 0 12px; color: var(--text-soft); }
  .pending-list { list-style: none; margin: 0; padding: 0; }
  .pending-list li { display: flex; align-items: center; gap: 12px; justify-content: space-between; padding: 8px 0; flex-wrap: wrap; }
  .pending-list .pending-path { min-width: 0; flex: 1 1 160px; overflow-wrap: anywhere; }
  .search-notice {
    display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap;
    margin: 4px 16px 10px; padding: 10px 14px;
    border: 1px solid color-mix(in srgb, var(--warn) 35%, var(--line));
    border-radius: 12px;
    background: color-mix(in srgb, var(--warn) 8%, var(--panel));
    font-size: 13px; color: var(--text);
  }
  .search-notice-text { flex: 1 1 200px; min-width: 0; }
  #load-more { display: block; margin: 16px auto; }
  .crumbs { display: flex; align-items: center; gap: 2px; flex: 1; min-width: 0; overflow-x: auto; scrollbar-width: none; white-space: nowrap; font-size: 20px; }
  .crumbs::-webkit-scrollbar { display: none; }
  .crumb { border: none; background: transparent; cursor: pointer; font-size: 20px; color: var(--text-soft); padding: 4px 8px; border-radius: 8px; max-width: 240px; overflow: hidden; text-overflow: ellipsis; flex-shrink: 0; }
  .crumb:hover { background: var(--hover); color: var(--text); }
  .crumb[aria-current="page"] { color: var(--text); cursor: default; }
  .crumb[aria-current="page"]:hover { background: transparent; }
  h1.crumb-heading { margin: 0; font-weight: 500; line-height: 1.3; max-width: 280px; }
  .crumb-sep { color: var(--text-soft); font-size: 16px; flex-shrink: 0; }
  .view-toggle { display: inline-flex; border: 1px solid var(--line); border-radius: 999px; overflow: hidden; flex-shrink: 0; }
  .seg {
    display: inline-flex; align-items: center; justify-content: center;
    width: 44px; height: 36px; border: none; background: transparent; cursor: pointer; color: var(--text-soft);
  }
  .seg + .seg { border-left: 1px solid var(--line); }
  .seg[aria-pressed="true"] { background: var(--active-pill); color: var(--active-text); }
  .view-toggle .seg:focus-visible { outline-offset: -2px; }

  .list-head, .row { display: grid; grid-template-columns: minmax(0,1fr) 110px 170px 48px; align-items: center; gap: 8px; }
  .list-head {
    padding: 6px 16px; font-size: 12.5px; color: var(--text-soft); font-weight: 500;
    border-bottom: 1px solid var(--line); position: sticky; top: 56px; background: var(--panel); z-index: 4;
  }
  .list-head-name { display: inline-flex; align-items: center; gap: 8px; min-width: 0; }
  .list-head .sortable { display: inline-flex; align-items: center; gap: 4px; border: none; background: none; padding: 4px 0; cursor: pointer; color: inherit; font: inherit; font-weight: 500; white-space: nowrap; }
  .list-head .sortable:hover { color: var(--text); }
  .list-head.as-grid {
    display: flex; align-items: center; gap: 6px; flex-wrap: wrap;
    padding: 6px 16px 10px;
  }
  .list-head.as-grid .list-head-name { display: contents; }
  .list-head.as-grid .sortable {
    padding: 5px 12px; border: 1px solid var(--line); border-radius: 999px;
  }
  .list-head.as-grid .sortable:hover { background: var(--hover); }
  .list-head.as-grid .sortable[aria-pressed="true"] {
    background: var(--active-pill); color: var(--active-text); border-color: transparent;
  }
  .list-head.as-grid > span { display: none; }
  .sort-arrow { font-size: 10px; }
  .bulk-bar {
    display: flex; align-items: center; gap: 8px; flex-wrap: wrap;
    margin: 4px 16px 8px; padding: 8px 12px;
    border: 1px solid color-mix(in srgb, var(--active-text) 28%, var(--line));
    border-radius: 12px;
    background: color-mix(in srgb, var(--active-pill) 72%, var(--panel));
  }
  .bulk-count { font-size: 13.5px; font-weight: 600; color: var(--active-text); margin-right: auto; white-space: nowrap; }
  .bulk-actions { display: inline-flex; align-items: center; gap: 6px; flex-wrap: wrap; }
  .bulk-bar .btn { display: inline-flex; align-items: center; gap: 6px; padding: 6px 14px; font-size: 13.5px; }
  .bulk-bar .btn:not(.danger) { border: 1px solid color-mix(in srgb, var(--active-text) 28%, var(--line)); background: var(--panel); }
  .select-check {
    position: relative; z-index: 2; flex-shrink: 0;
    display: inline-flex; align-items: center; justify-content: center;
    width: 30px; height: 30px; padding: 0; border: none; border-radius: 8px;
    background: transparent; color: var(--text-soft); cursor: pointer;
  }
  .select-check:hover { background: color-mix(in srgb, var(--text-soft) 16%, transparent); }
  .select-check .check-box {
    width: 18px; height: 18px; border-radius: 5px;
    border: 1.5px solid var(--text-soft); background: var(--panel);
    display: inline-flex; align-items: center; justify-content: center;
    color: transparent; transition: background .12s, border-color .12s, color .12s;
  }
  .select-check[aria-checked="true"] .check-box,
  .select-check[aria-checked="mixed"] .check-box {
    background: var(--active-text); border-color: var(--active-text); color: var(--panel);
  }
  .select-check .check-mark, .select-check .check-mixed { display: none; }
  .select-check[aria-checked="true"] .check-mark { display: inline-flex; }
  .select-check[aria-checked="mixed"] .check-mixed { display: inline-flex; }
  .rows { list-style: none; margin: 0; padding: 0; }
  .row { position: relative; padding: 0 16px; height: 48px; border-bottom: 1px solid var(--line); }
  .row:hover { background: var(--hover); }
  .row.selected { background: color-mix(in srgb, var(--active-pill) 52%, var(--panel)); }
  .row.selected:hover { background: color-mix(in srgb, var(--active-pill) 70%, var(--panel)); }
  .row.is-dragging, .card.is-dragging { opacity: .48; }
  .drop-target {
    outline: 2px dashed var(--accent) !important; outline-offset: -2px;
    background: var(--active-pill) !important;
  }
  .row-link { position: absolute; inset: 0; border: none; background: transparent; cursor: pointer; border-radius: 4px; z-index: 1; }
  .row .row-link:focus-visible { outline-offset: -2px; }
  .card .row-link:focus-visible { outline-offset: -2px; border-radius: 11px; }
  .card .kebab:focus-visible, .card .card-check:focus-visible { outline-offset: -2px; }
  .row-name { display: flex; align-items: center; gap: 10px; min-width: 0; font-size: 14px; }
  .row-name .name-text { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .row-name .name-sub { display: block; font-size: 12px; color: var(--text-soft); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .row-name .row-mobile-size { display: none; }
  .row-size, .row-time { font-size: 13px; color: var(--text-soft); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .kebab {
    position: relative; z-index: 2; justify-self: end;
    display: inline-flex; align-items: center; justify-content: center;
    width: 38px; height: 38px; border: none; border-radius: 50%;
    background: transparent; color: var(--text-soft); cursor: pointer;
  }
  .kebab:hover { background: color-mix(in srgb, var(--text-soft) 16%, transparent); color: var(--text); }

  .cards { display: grid; grid-template-columns: repeat(auto-fill, minmax(208px, 1fr)); gap: 14px; padding: 12px 16px; }
  .card {
    position: relative; border: 1px solid var(--line); border-radius: 12px; overflow: hidden;
    background: var(--panel); transition: box-shadow .12s, background .12s, border-color .12s;
  }
  .card:hover { background: var(--hover); box-shadow: var(--shadow); }
  .card.selected { border-color: var(--active-text); background: color-mix(in srgb, var(--active-pill) 45%, var(--panel)); }
  .card-check {
    position: absolute; top: 6px; left: 6px; z-index: 2;
    background: color-mix(in srgb, var(--panel) 84%, transparent);
    border-radius: 8px;
  }
  .card-thumb {
    position: relative; height: 110px; display: flex; align-items: center; justify-content: center;
    background: color-mix(in srgb, var(--card-accent, var(--accent)) 9%, var(--bg));
    color: var(--card-accent, var(--accent)); overflow: hidden;
  }
  .card-thumb-img {
    position: absolute; inset: 0; width: 100%; height: 100%;
    object-fit: cover; display: block; background: var(--bg);
  }
  .card-foot { display: flex; align-items: center; gap: 8px; padding: 10px 6px 10px 12px; }
  .card-meta { flex: 1; min-width: 0; }
  .card-name { font-size: 13.5px; font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .card-sub { font-size: 11.5px; color: var(--text-soft); overflow: hidden; text-overflow: ellipsis; white-space: nowrap; margin-top: 1px; }
  .card-time { font-size: 12px; color: var(--text-soft); margin-top: 1px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .type-icon {
    width: 26px; height: 26px; border-radius: 7px; align-items: center; justify-content: center;
    display: inline-flex; color: #fff; flex-shrink: 0;
  }

  .state { text-align: center; color: var(--text-soft); padding: 64px 24px; }
  .state .state-icon { color: var(--text-soft); margin-bottom: 12px; }
  .state h2 { margin: 0 0 4px; font-size: 16px; font-weight: 500; color: var(--text); }
  .state p { margin: 0; font-size: 13.5px; }
  .state .state-actions { margin-top: 16px; display: flex; align-items: center; justify-content: center; gap: 8px; flex-wrap: wrap; }
  .state.is-skeleton { text-align: left; padding: 8px 16px; }
  .skel-rows { display: flex; flex-direction: column; }
  .skel-row { display: flex; align-items: center; gap: 12px; height: 48px; border-bottom: 1px solid var(--line); }
  .skel-cards { display: grid; grid-template-columns: repeat(auto-fill, minmax(208px, 1fr)); gap: 14px; padding: 4px 0; }
  .skel-card { border: 1px solid var(--line); border-radius: 12px; overflow: hidden; padding-bottom: 12px; }
  .skel-box { background: var(--hover); border-radius: 6px; animation: skel-pulse 1.4s ease-in-out infinite; }
  @keyframes skel-pulse { 0%, 100% { opacity: 1; } 50% { opacity: .45; } }

  .float-menu {
    position: fixed; z-index: 50; min-width: 210px; padding: 6px;
    background: var(--panel); border: 1px solid var(--line); border-radius: 12px;
    box-shadow: var(--shadow-lg); display: none; flex-direction: column;
  }
  .float-menu.open { display: flex; }
  .menu-item {
    display: flex; align-items: center; gap: 12px; width: 100%;
    padding: 9px 14px; border: none; border-radius: 8px; background: transparent;
    font-size: 14px; text-align: left; cursor: pointer; color: var(--text);
  }
  .menu-item:hover { background: var(--hover); }
  .menu-item.danger { color: var(--danger); }
  .menu-icon { display: inline-flex; color: var(--text-soft); }
  .menu-item.danger .menu-icon { color: inherit; }
  .menu-sep { height: 1px; margin: 5px 8px; background: var(--line); border: none; }

  dialog {
    border: none; border-radius: 16px; padding: 22px 24px; width: min(400px, calc(100vw - 48px));
    background: var(--panel); color: var(--text); box-shadow: var(--shadow-lg);
  }
  dialog::backdrop { background: rgba(15,17,21,.4); }
  dialog h2 { margin: 0 0 14px; font-size: 17px; font-weight: 600; }
  dialog p { margin: 0 0 8px; font-size: 14px; color: var(--text-soft); line-height: 1.5; overflow-wrap: anywhere; }
  dialog label { display: block; margin: 0 0 6px; font-size: 13px; font-weight: 500; color: var(--text-soft); }
  dialog input[type="text"], dialog select {
    width: 100%; padding: 10px 12px; font-size: 14px; color: var(--text);
    border: 1px solid var(--line); border-radius: 8px; background: var(--bg); outline: none;
  }
  dialog input[type="text"]:focus, dialog select:focus { border-color: var(--focus); box-shadow: 0 0 0 3px color-mix(in srgb, var(--focus) 18%, transparent); }
  .dialog-field { margin-top: 12px; }
  .field-error { margin: 6px 0 0; font-size: 13px; color: var(--danger); }
  .dialog-actions { display: flex; justify-content: flex-end; gap: 8px; margin-top: 18px; }
  .btn {
    padding: 8px 18px; border-radius: 999px; border: none; cursor: pointer;
    font-size: 14px; font-weight: 500; background: transparent; color: var(--active-text);
  }
  .btn:hover { background: var(--hover); }
  .btn.primary { background: var(--active-text); color: var(--panel); }
  .btn.primary:hover { filter: brightness(1.08); }
  .btn.primary:disabled:hover { background: var(--active-text); }
  .btn.danger { background: #b91c1c; color: #fff; }
  .btn.danger:hover { filter: brightness(1.08); }
  .btn.danger:disabled:hover { background: #b91c1c; }
  .shortcut-list { margin: 0; display: grid; grid-template-columns: auto 1fr; gap: 10px 16px; align-items: center; }
  .shortcut-list dt { margin: 0; display: flex; align-items: center; gap: 4px; flex-wrap: wrap; }
  .shortcut-list dd { margin: 0; font-size: 13.5px; color: var(--text-soft); line-height: 1.4; }
  kbd {
    display: inline-flex; align-items: center; justify-content: center; min-width: 24px;
    padding: 2px 7px; border-radius: 6px; border: 1px solid var(--line);
    background: var(--bg); color: var(--text);
    font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
    font-size: 12px; font-weight: 600; line-height: 1.4;
  }

  /* ---- Preview overlay ---- */
  .preview {
    position: fixed; inset: 0; z-index: 70; background: rgba(10,12,16,.88);
    display: none; flex-direction: column;
  }
  .preview.open { display: flex; }
  .preview-bar { display: flex; align-items: center; gap: 8px; padding: 12px 18px; color: #e5e7eb; }
  .preview-title-wrap { flex: 1; min-width: 0; display: flex; flex-direction: column; gap: 2px; }
  .preview-bar .preview-name { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-size: 14.5px; font-weight: 500; }
  .preview-bar .preview-meta { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; font-size: 12px; color: #cbd5e1; }
  .preview-nav { display: inline-flex; align-items: center; gap: 2px; flex-shrink: 0; }
  .preview-pos { font-size: 12.5px; color: #cbd5e1; min-width: 42px; text-align: center; white-space: nowrap; }
  .preview-bar .icon-btn { color: #cbd5e1; }
  .preview-bar .icon-btn:hover { background: rgba(255,255,255,.12); color: #fff; }
  .preview-bar .icon-btn:disabled { opacity: .35; }
  .preview-bar .icon-btn:disabled:hover { background: transparent; color: #cbd5e1; }
  .preview-body { flex: 1; min-height: 0; display: flex; align-items: center; justify-content: center; padding: 0 24px 24px; }
  .preview-body img { max-width: 100%; max-height: 100%; border-radius: 8px; box-shadow: var(--shadow-lg); }
  .preview-body video { max-width: 100%; max-height: 100%; border-radius: 8px; box-shadow: var(--shadow-lg); background: #000; }
  .preview-audio-card {
    width: min(460px, 100%); padding: 24px; border-radius: 14px;
    background: var(--panel); border: 1px solid var(--line); box-shadow: var(--shadow-lg);
    display: flex; flex-direction: column; align-items: center; gap: 14px;
    color: var(--text); text-align: center;
  }
  .preview-audio-icon .type-icon { width: 52px; height: 52px; border-radius: 14px; }
  .preview-audio-name { max-width: 100%; font-size: 14.5px; font-weight: 500; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .preview-audio-card audio { width: 100%; }
  .preview-body pre {
    width: min(860px, 100%); max-height: 100%; overflow: auto; margin: 0;
    background: var(--panel); color: var(--text); border: 1px solid var(--line); border-radius: 12px; padding: 18px;
    font-size: 13px; line-height: 1.5; white-space: pre-wrap; overflow-wrap: anywhere;
  }
  .result-paths {
    white-space: pre-wrap; overflow-wrap: anywhere; max-height: 40vh; overflow: auto;
    padding: 10px 12px; border-radius: 8px; border: 1px solid var(--line);
    background: var(--bg); font-size: 12.5px; line-height: 1.5; margin: 8px 0 0;
  }
  .preview-body .preview-fallback { color: #e5e7eb; text-align: center; display: flex; flex-direction: column; gap: 14px; align-items: center; }
  .preview-body .preview-fallback .btn { color: #e5e7eb; border: 1px solid rgba(255,255,255,.28); }
  .preview-body .preview-fallback .btn:hover { background: rgba(255,255,255,.14); }
  .preview-body .preview-fallback .btn.primary { background: #ffffff; color: #0f1115; border-color: transparent; }

  /* ---- Upload tray ---- */
  .tray {
    position: fixed; right: 18px; bottom: 18px; z-index: 55; width: min(340px, calc(100vw - 36px));
    background: var(--panel); border: 1px solid var(--line); border-radius: 14px;
    box-shadow: var(--shadow-lg); overflow: hidden; display: none;
  }
  .tray.open { display: block; }
  .tray-head { display: flex; align-items: center; gap: 8px; padding: 10px 14px; font-size: 13.5px; font-weight: 600; border-bottom: 1px solid var(--line); }
  .tray-head .tray-progress { font-size: 12px; font-weight: 500; color: var(--text-soft); white-space: nowrap; }
  .tray-head .spacer { flex: 1; }
  .tray-list { list-style: none; margin: 0; padding: 6px 0; max-height: 240px; overflow-y: auto; }
  .tray-list li { display: flex; align-items: center; gap: 8px; padding: 7px 14px; font-size: 13px; }
  .tray-list .tray-name { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
  .tray-list .tray-status { font-size: 12px; color: var(--text-soft); flex-shrink: 0; }
  .tray-list .ok { color: var(--ok); } .tray-list .fail { color: var(--danger); }
  .tray-retry {
    padding: 4px 10px; border-radius: 999px; border: 1px solid var(--line);
    background: transparent; color: var(--active-text); font-size: 12px; font-weight: 500;
    cursor: pointer; flex-shrink: 0;
  }
  .tray-retry:hover { background: var(--hover); }
  .spin {
    width: 14px; height: 14px; border-radius: 50%; flex-shrink: 0;
    border: 2px solid var(--line); border-top-color: var(--accent);
    animation: spin .8s linear infinite;
  }
  @keyframes spin { to { transform: rotate(360deg); } }

  /* ---- Drop overlay ---- */
  .drop-overlay {
    position: absolute; inset: 8px; z-index: 30; border: 2px dashed var(--accent); border-radius: 14px;
    background: color-mix(in srgb, var(--accent) 8%, var(--panel));
    display: none; align-items: center; justify-content: center;
    color: var(--accent); font-size: 16px; font-weight: 600; pointer-events: none;
  }
  .drop-overlay.active { display: flex; }

  .toast {
    position: fixed; left: 20px; bottom: 20px; z-index: 80;
    padding: 12px 20px; border-radius: 10px; font-size: 14px;
    background: #1f2937; color: #f9fafb; box-shadow: var(--shadow-lg);
    opacity: 0; transform: translateY(8px); transition: opacity .18s, transform .18s;
    pointer-events: none; max-width: min(420px, calc(100vw - 40px));
  }
  [data-theme="dark"] .toast { background: #e5e7eb; color: #111827; }
  .toast.show { opacity: 1; transform: none; }

  .fab {
    display: none; position: fixed; right: 18px; bottom: 18px; z-index: 40;
    width: 56px; height: 56px; border-radius: 16px; border: none; cursor: pointer;
    background: var(--panel); color: var(--active-text); box-shadow: var(--shadow-lg);
    align-items: center; justify-content: center;
  }

  @media (max-width: 820px) {
    aside { display: none; }
    .mobile-nav { display: flex; }
    main { margin: 0 10px 10px; padding-bottom: 84px; }
    .main-head { padding: 6px 8px 6px 12px; min-height: 58px; }
    .list-head { top: 58px; }
    .fab { display: inline-flex; }
    header.app { padding: 8px 12px; gap: 6px; }
    .brand { min-width: 44px; min-height: 44px; justify-content: center; border-radius: 10px; }
    .user-chip .user-name { display: none; }
    .brand .brand-text { display: none; }
    .search input { min-height: 44px; padding: 11px 48px 11px 44px; }
    .search-clear { width: 44px; height: 44px; right: 0; }
    .icon-btn { width: 44px; height: 44px; }
    .tray-close { width: 44px; height: 44px; }
    .text-btn { min-height: 44px; min-width: 44px; padding: 10px 10px; display: inline-flex; align-items: center; justify-content: center; }
    .lang-btn { min-width: 44px; height: 44px; }
    .mobile-nav .nav-item { min-height: 44px; padding: 8px 14px; }
    button.crumb { min-height: 44px; min-width: 44px; display: inline-flex; align-items: center; justify-content: center; }
    .tray-retry { min-height: 44px; padding: 10px 14px; }
    .seg { width: 44px; height: 44px; }
    .list-head .sortable { min-width: 44px; min-height: 44px; padding: 8px 4px; justify-content: flex-start; }
    .list-head.as-grid .sortable { min-width: 44px; min-height: 44px; padding: 8px 14px; justify-content: center; }
    .select-check { width: 44px; height: 44px; }
    .row .select-check { margin: 0 -6px 0 -10px; }
    .list-head:not(.as-grid) .select-check { margin: 0 -6px 0 -10px; }
    .card-check { top: 4px; left: 4px; }
    .bulk-bar { margin: 4px 10px 8px; padding: 8px 10px; }
    .bulk-bar .btn { min-height: 44px; padding: 8px 12px; }
    .kebab { width: 44px; height: 44px; }
    .row { min-height: 52px; height: auto; padding: 4px 12px 4px 16px; }
    .btn { min-height: 44px; padding: 10px 18px; display: inline-flex; align-items: center; justify-content: center; }
    .menu-item { min-height: 44px; padding: 10px 14px; }
    dialog input[type="text"], dialog select { min-height: 44px; }
    .tray { bottom: 84px; }
    .toast { bottom: 84px; }
  }
  @media (max-width: 640px) {
    header.app { flex-wrap: wrap; }
    .header-actions { gap: 4px; }
    .search { order: 3; flex: 1 0 100%; max-width: none; }
    .crumbs, .crumb, h1.crumb-heading { font-size: 17px; }
    .crumb { padding: 4px 6px; }
    .list-head:not(.as-grid), .row { grid-template-columns: minmax(0,1fr) 100px 44px; gap: 4px; padding-left: 8px; padding-right: 4px; }
    .list-head:not(.as-grid) .sortable { font-size: 12px; padding: 8px 2px; }
    .list-head:not(.as-grid) .sortable.col-size, .row-size { display: none; }
    .row .select-check, .list-head:not(.as-grid) .select-check { margin: 0 -6px; }
    .list-head.as-grid { padding: 4px 8px 8px; gap: 4px; }
    .list-head.as-grid .sortable { padding: 8px 10px; font-size: 12.5px; }
    .row-name { gap: 6px; }
    .row-time { font-size: 12px; }
    .row-name .row-mobile-size { display: block; }
    .state.is-skeleton { padding: 8px; }
    .cards, .skel-cards { grid-template-columns: repeat(auto-fill, minmax(140px, 1fr)); gap: 10px; }
    .cards { padding: 10px 8px; }
    .card-thumb { height: 84px; }
    .card-foot { padding: 8px 2px 8px 10px; gap: 2px; }
    .card-foot .type-icon { display: none; }
    .preview-bar { padding: 8px 10px; gap: 4px; }
  }
  @media (prefers-reduced-motion: reduce) {
    .spin, .icon-btn.spinning svg, .skel-box { animation: none; }
    .card, .toast, .select-check .check-box { transition: none; }
  }
</style>
</head>
<body>
  <!-- ---- Boot splash: shown until the session check settles ---- -->
  <div class="splash" id="splash">
    <div class="splash-card">
      <span class="mark">${svg(ICON_HDD, 17)}</span>
      <div id="splash-status" role="status" aria-live="polite">
        <h1 id="splash-text" data-i18n="loading">${CATALOGS.en.loading}</h1>
      </div>
      <p id="splash-body" class="splash-body" hidden></p>
      <div class="splash-actions" id="splash-actions" hidden>
        <button type="button" class="btn primary" id="splash-retry" hidden data-i18n="retry">${CATALOGS.en.retry}</button>
        <button type="button" class="btn" id="splash-logout" hidden data-i18n="logout">${CATALOGS.en.logout}</button>
      </div>
    </div>
  </div>

  <!-- ---- Drive ---- -->
  <div id="app" hidden style="display:flex;flex-direction:column;flex:1;min-height:0">
  <a class="skip-link" href="#main" data-i18n="skipToContent">${CATALOGS.en.skipToContent}</a>
  <header class="app">
    <a class="brand" id="brand-link" href="/" aria-label="Takos Storage"><span class="mark">${svg(ICON_HDD, 17)}</span><span class="brand-text"><b>Takos</b> <span style="color:var(--text-soft);font-weight:400">Storage</span></span></a>
    <div class="search">
      <span class="search-icon">${svg(ICON_SEARCH, 18)}</span>
      <input id="q" name="q" type="search" data-i18n-placeholder="searchPlaceholder" data-i18n-label="searchPlaceholder" placeholder="${CATALOGS.en.searchPlaceholder}" aria-label="${CATALOGS.en.searchPlaceholder}" autocomplete="off">
      <button type="button" class="search-clear" id="q-clear" data-i18n-label="clearSearch" aria-label="${CATALOGS.en.clearSearch}" hidden>${svg(ICON_X, 15)}</button>
    </div>
    <div class="header-actions">
      <span class="user-chip" id="user-chip" role="img" hidden><span class="avatar" id="user-avatar" aria-hidden="true"></span><span class="user-name" id="user-name"></span></span>
      <button type="button" class="text-btn" id="logout" hidden data-i18n="logout">${CATALOGS.en.logout}</button>
      <button id="shortcuts-btn" class="icon-btn" type="button" data-i18n-label="shortcutsTitle" aria-label="${CATALOGS.en.shortcutsTitle}" title="${CATALOGS.en.shortcutsTitle}">${svg(ICON_HELP, 18)}</button>
      <button id="lang-toggle" class="lang-btn" type="button" aria-label="${CATALOGS.en.switchLang}" title="${CATALOGS.en.switchLang}">EN</button>
      <button id="theme-toggle" class="icon-btn" type="button" data-i18n-label="toggleTheme" aria-label="${CATALOGS.en.toggleTheme}"></button>
    </div>
  </header>

  <nav class="mobile-nav" data-i18n-label="navLabel" aria-label="${CATALOGS.en.navLabel}">
    <button type="button" class="nav-item" data-nav="files" aria-pressed="true">
      <span class="nav-icon">${svg(ICON_FOLDER, 16)}</span><span data-i18n="navFiles">${CATALOGS.en.navFiles}</span>
    </button>
    <button type="button" class="nav-item" data-nav="recent" aria-pressed="false">
      <span class="nav-icon">${svg(ICON_CLOCK, 16)}</span><span data-i18n="navRecent">${CATALOGS.en.navRecent}</span>
    </button>
    <span class="mobile-usage"><span id="mobile-usage-text"></span><span class="warn" id="mobile-usage-truncated" hidden role="img" data-i18n-label="usageTruncated" aria-label="${CATALOGS.en.usageTruncated}" title="${CATALOGS.en.usageTruncated}">•</span></span>
  </nav>

  <div class="layout">
    <aside>
      <button type="button" class="new-btn" id="new-btn" aria-haspopup="menu" aria-expanded="false">
        ${svg(ICON_PLUS, 22)}<span data-i18n="newButton">${CATALOGS.en.newButton}</span>
      </button>
      <nav id="side-nav" data-i18n-label="navLabel" aria-label="${CATALOGS.en.navLabel}">
        <button type="button" class="nav-item" data-nav="files" data-folder-path="" aria-pressed="true">
          <span class="nav-icon">${svg(ICON_FOLDER, 18)}</span><span data-i18n="navFiles">${CATALOGS.en.navFiles}</span>
        </button>
        <button type="button" class="nav-item" data-nav="recent" aria-pressed="false">
          <span class="nav-icon">${svg(ICON_CLOCK, 18)}</span><span data-i18n="navRecent">${CATALOGS.en.navRecent}</span>
        </button>
      </nav>
      <div class="usage">
        <span class="usage-line">${svg(ICON_HDD, 15)}<span id="usage-text"></span></span>
        <span class="usage-line warn" id="usage-truncated" hidden data-i18n="usageTruncated">${CATALOGS.en.usageTruncated}</span>
      </div>
    </aside>

    <main id="main" tabindex="-1">
      <div class="main-head">
        <nav class="crumbs" id="crumbs" data-i18n-label="breadcrumbLabel" aria-label="${CATALOGS.en.breadcrumbLabel}"></nav>
        <div class="main-head-actions">
          <button type="button" class="icon-btn" id="refresh-btn" data-i18n-label="refresh" aria-label="${CATALOGS.en.refresh}">${svg(ICON_REFRESH, 17)}</button>
          <div class="view-toggle" role="group" data-i18n-label="viewLabel" aria-label="${CATALOGS.en.viewLabel}">
            <button type="button" class="seg" data-view="list" aria-pressed="true" data-i18n-label="viewList" aria-label="${CATALOGS.en.viewList}">${svg(ICON_LIST, 18)}</button>
            <button type="button" class="seg" data-view="grid" aria-pressed="false" data-i18n-label="viewGrid" aria-label="${CATALOGS.en.viewGrid}">${svg(ICON_GRID, 18)}</button>
          </div>
        </div>
      </div>

      <section id="pending-deletions" class="pending-deletions" aria-labelledby="pending-title" hidden>
        <h2 id="pending-title" data-i18n="pendingTitle">${CATALOGS.en.pendingTitle}</h2>
        <p data-i18n="pendingBody">${CATALOGS.en.pendingBody}</p>
        <ul id="pending-list" class="pending-list"></ul>
      </section>
      <div id="search-truncated" class="search-notice" role="status" aria-live="polite" hidden>
        <span class="search-notice-text" data-i18n="searchTruncated">${CATALOGS.en.searchTruncated}</span>
        <button type="button" class="btn primary" id="search-load-more" data-i18n="loadMore">${CATALOGS.en.loadMore}</button>
      </div>
      <div id="bulk-bar" class="bulk-bar" role="region" data-i18n-label="bulkRegionLabel" aria-label="${CATALOGS.en.bulkRegionLabel}" hidden>
        <span id="bulk-count" class="bulk-count" role="status" aria-live="polite"></span>
        <div class="bulk-actions">
          <button type="button" class="btn" id="bulk-move">${svg(ICON_MOVE, 16)}<span data-i18n="bulkMove">${CATALOGS.en.bulkMove}</span></button>
          <button type="button" class="btn danger" id="bulk-delete" data-i18n="bulkDelete">${CATALOGS.en.bulkDelete}</button>
          <button type="button" class="btn" id="bulk-clear" data-i18n="bulkClear">${CATALOGS.en.bulkClear}</button>
        </div>
      </div>
      <div class="list-head" id="list-head" role="group" data-i18n-label="sortLabel" aria-label="${CATALOGS.en.sortLabel}">
        <div class="list-head-name">
          <button type="button" role="checkbox" class="select-check" id="select-all" aria-checked="false" aria-label="${CATALOGS.en.selectAll}" title="${CATALOGS.en.selectAll}"><span class="check-box" aria-hidden="true"><span class="check-mark">${svg(ICON_CHECK, 13)}</span><span class="check-mixed">${svg(ICON_MINUS, 13)}</span></span></button>
          <button type="button" class="sortable" data-sort="name" aria-pressed="false" aria-label="${CATALOGS.en.sortAction.replace("{label}", CATALOGS.en.colName)}"><span data-i18n="colName">${CATALOGS.en.colName}</span><span class="sort-arrow" data-arrow="name" aria-hidden="true"></span></button>
        </div>
        <button type="button" class="sortable col-size" data-sort="size" aria-pressed="false" aria-label="${CATALOGS.en.sortAction.replace("{label}", CATALOGS.en.colSize)}"><span data-i18n="colSize">${CATALOGS.en.colSize}</span><span class="sort-arrow" data-arrow="size" aria-hidden="true"></span></button>
        <button type="button" class="sortable" data-sort="uploaded" aria-pressed="true" aria-label="${CATALOGS.en.sortBy.replace("{label}", CATALOGS.en.colUpdated).replace("{dir}", CATALOGS.en.sortDesc)}"><span data-i18n="colUpdated">${CATALOGS.en.colUpdated}</span><span class="sort-arrow" data-arrow="uploaded" aria-hidden="true">▼</span></button>
        <span></span>
      </div>
      <ul class="rows" id="rows"></ul>
      <div class="cards" id="cards" hidden></div>
      <div class="state" id="state" hidden></div>
      <button type="button" class="btn" id="load-more" hidden data-i18n="loadMore">${CATALOGS.en.loadMore}</button>
      <div class="drop-overlay" id="drop-overlay"><span data-i18n="dropHint">${CATALOGS.en.dropHint}</span></div>
    </main>
  </div>
  </div>

  <button type="button" class="fab" id="fab" aria-haspopup="menu" aria-expanded="false" data-i18n-label="newButton" aria-label="${CATALOGS.en.newButton}" hidden>${svg(ICON_PLUS, 24)}</button>

  <input type="file" id="file-input" multiple hidden>

  <div class="float-menu" id="new-menu" role="menu">
    <button type="button" role="menuitem" class="menu-item" data-new="upload"><span class="menu-icon">${svg(ICON_UPLOAD, 18)}</span><span data-i18n="actionUpload">${CATALOGS.en.actionUpload}</span></button>
    <button type="button" role="menuitem" class="menu-item" data-new="folder"><span class="menu-icon">${svg(ICON_FOLDER, 18)}</span><span data-i18n="actionNewFolder">${CATALOGS.en.actionNewFolder}</span></button>
  </div>

  <div class="float-menu" id="item-menu" role="menu">
    <button type="button" role="menuitem" class="menu-item" data-action="open"><span class="menu-icon">${svg('<path d="M5 12h14"/><path d="m13 6 6 6-6 6"/>', 18)}</span><span data-i18n="menuOpen">${CATALOGS.en.menuOpen}</span></button>
    <button type="button" role="menuitem" class="menu-item" data-action="download"><span class="menu-icon">${svg('<path d="M12 3v12"/><path d="m7 10 5 5 5-5"/><path d="M5 21h14"/>', 18)}</span><span data-i18n="menuDownload">${CATALOGS.en.menuDownload}</span></button>
    <button type="button" role="menuitem" class="menu-item" data-action="rename"><span class="menu-icon">${svg('<path d="M17 3a2.8 2.8 0 1 1 4 4L7.5 20.5 2 22l1.5-5.5Z"/>', 18)}</span><span data-i18n="menuRename">${CATALOGS.en.menuRename}</span></button>
    <button type="button" role="menuitem" class="menu-item" data-action="move"><span class="menu-icon">${svg(ICON_MOVE, 18)}</span><span data-i18n="menuMove">${CATALOGS.en.menuMove}</span></button>
    <hr class="menu-sep">
    <button type="button" role="menuitem" class="menu-item danger" data-action="delete"><span class="menu-icon">${svg('<path d="M3 6h18"/><path d="M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6"/><path d="M8 6V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2"/>', 18)}</span><span data-i18n="menuDelete">${CATALOGS.en.menuDelete}</span></button>
  </div>

  <dialog id="name-dialog" aria-labelledby="name-dialog-title">
    <h2 id="name-dialog-title"></h2>
    <p id="name-dialog-note" hidden></p>
    <form method="dialog" id="name-form">
      <label for="name-input" id="name-input-label"></label>
      <input type="text" id="name-input" name="name" autocomplete="off" aria-describedby="name-error">
      <p class="field-error" id="name-error" role="alert" hidden></p>
      <div class="dialog-actions">
        <button type="button" class="btn" data-close data-i18n="cancel">${CATALOGS.en.cancel}</button>
        <button type="submit" class="btn primary" data-i18n="save">${CATALOGS.en.save}</button>
      </div>
    </form>
  </dialog>

  <dialog id="move-dialog" aria-labelledby="move-dialog-title">
    <h2 id="move-dialog-title" data-i18n="moveTitle">${CATALOGS.en.moveTitle}</h2>
    <p id="move-dialog-item"></p>
    <p id="move-dialog-note" hidden></p>
    <form method="dialog" id="move-form">
      <label for="move-folder" data-i18n="moveFolderLabel">${CATALOGS.en.moveFolderLabel}</label>
      <select id="move-folder" name="folder" aria-describedby="move-error"></select>
      <div class="dialog-field" id="move-custom-wrap" hidden>
        <label for="move-custom-input" data-i18n="moveCustomLabel">${CATALOGS.en.moveCustomLabel}</label>
        <input type="text" id="move-custom-input" name="customFolder" autocomplete="off" data-i18n-placeholder="moveCustomPlaceholder" placeholder="${CATALOGS.en.moveCustomPlaceholder}" aria-describedby="move-error">
      </div>
      <p class="field-error" id="move-error" role="alert" hidden></p>
      <div class="dialog-actions">
        <button type="button" class="btn" data-close data-i18n="cancel">${CATALOGS.en.cancel}</button>
        <button type="submit" class="btn primary" data-i18n="moveConfirm">${CATALOGS.en.moveConfirm}</button>
      </div>
    </form>
  </dialog>

  <dialog id="delete-dialog" aria-labelledby="delete-title">
    <h2 id="delete-title" data-i18n="deleteTitle">${CATALOGS.en.deleteTitle}</h2>
    <p id="delete-body"></p>
    <div class="dialog-actions">
      <button type="button" class="btn" data-close data-i18n="cancel">${CATALOGS.en.cancel}</button>
      <button type="button" class="btn danger" id="delete-confirm" data-i18n="deleteConfirm">${CATALOGS.en.deleteConfirm}</button>
    </div>
  </dialog>

  <dialog id="cleanup-dialog" aria-labelledby="cleanup-title">
    <h2 id="cleanup-title" data-i18n="cleanupTitle">${CATALOGS.en.cleanupTitle}</h2>
    <p id="cleanup-body"></p>
    <div class="dialog-actions">
      <button type="button" class="btn" data-close data-i18n="cancel">${CATALOGS.en.cancel}</button>
      <button type="button" class="btn primary" id="cleanup-confirm" data-i18n="cleanupAction">${CATALOGS.en.cleanupAction}</button>
    </div>
  </dialog>

  <dialog id="folder-result-dialog" aria-labelledby="folder-result-title">
    <h2 id="folder-result-title" data-i18n="folderResultTitle">${CATALOGS.en.folderResultTitle}</h2>
    <p id="folder-result-message"></p>
    <pre id="folder-result-paths" class="result-paths" tabindex="0"></pre>
    <div class="dialog-actions">
      <button type="button" class="btn" data-close data-i18n="folderDismiss">${CATALOGS.en.folderDismiss}</button>
    </div>
  </dialog>

  <dialog id="shortcuts-dialog" aria-labelledby="shortcuts-title">
    <h2 id="shortcuts-title" data-i18n="shortcutsTitle">${CATALOGS.en.shortcutsTitle}</h2>
    <dl class="shortcut-list">
      <dt><kbd>/</kbd></dt><dd data-i18n="shortcutSearch">${CATALOGS.en.shortcutSearch}</dd>
      <dt><kbd>n</kbd></dt><dd data-i18n="shortcutNewFolder">${CATALOGS.en.shortcutNewFolder}</dd>
      <dt><kbd>u</kbd></dt><dd data-i18n="shortcutUpload">${CATALOGS.en.shortcutUpload}</dd>
      <dt><kbd>Ctrl/⌘</kbd><kbd>A</kbd></dt><dd data-i18n="shortcutSelectAll">${CATALOGS.en.shortcutSelectAll}</dd>
      <dt><kbd>↑</kbd><kbd>↓</kbd><kbd>←</kbd><kbd>→</kbd></dt><dd data-i18n="shortcutNav">${CATALOGS.en.shortcutNav}</dd>
      <dt><kbd>Backspace</kbd></dt><dd data-i18n="shortcutUp">${CATALOGS.en.shortcutUp}</dd>
      <dt><kbd>Esc</kbd></dt><dd data-i18n="shortcutEsc">${CATALOGS.en.shortcutEsc}</dd>
      <dt><kbd>?</kbd></dt><dd data-i18n="shortcutHelp">${CATALOGS.en.shortcutHelp}</dd>
    </dl>
    <div class="dialog-actions">
      <button type="button" class="btn primary" data-close data-i18n="close">${CATALOGS.en.close}</button>
    </div>
  </dialog>

  <div class="preview" id="preview" role="dialog" aria-modal="true" aria-labelledby="preview-name" tabindex="-1">
    <div class="preview-bar">
      <div class="preview-title-wrap">
        <span class="preview-name" id="preview-name"></span>
        <span class="preview-meta" id="preview-meta"></span>
      </div>
      <div class="preview-nav" id="preview-nav" hidden>
        <button type="button" class="icon-btn" id="preview-prev" data-i18n-label="previewPrev" aria-label="${CATALOGS.en.previewPrev}">${svg(ICON_CHEVRON_LEFT, 18)}</button>
        <span class="preview-pos" id="preview-pos"></span>
        <button type="button" class="icon-btn" id="preview-next" data-i18n-label="previewNext" aria-label="${CATALOGS.en.previewNext}">${svg(ICON_CHEVRON_RIGHT, 18)}</button>
      </div>
      <button type="button" class="icon-btn" id="preview-download" data-i18n-label="download" aria-label="${CATALOGS.en.download}">${svg('<path d="M12 3v12"/><path d="m7 10 5 5 5-5"/><path d="M5 21h14"/>', 18)}</button>
      <button type="button" class="icon-btn" id="preview-close" data-i18n-label="close" aria-label="${CATALOGS.en.close}">${svg(ICON_X, 18)}</button>
    </div>
    <div class="preview-body" id="preview-body"></div>
    <span class="sr-only" id="preview-focus-end" tabindex="0" hidden></span>
  </div>

  <div class="tray" id="tray" role="region" aria-labelledby="tray-title">
    <div class="tray-head"><span id="tray-title" data-i18n="upTrayTitle">${CATALOGS.en.upTrayTitle}</span><span class="tray-progress" id="tray-progress" aria-live="polite"></span><span class="spacer"></span>
      <button type="button" class="icon-btn tray-close" id="tray-close" data-i18n-label="close" aria-label="${CATALOGS.en.close}">${svg(ICON_X, 15)}</button>
    </div>
    <ul class="tray-list" id="tray-list"></ul>
  </div>

  <div class="toast" id="toast" role="status" aria-live="polite"></div>
  <div class="toast" id="folder-progress" role="status" aria-live="polite" hidden></div>

<script>
(function () {
  "use strict";
  var I18N = ${JSON.stringify(CATALOGS)};

  // ---- Language ----
  var lang = "en";
  try {
    var storedLang = localStorage.getItem("takos-lang");
    if (storedLang === "ja" || storedLang === "en") lang = storedLang;
    else lang = ((navigator.language || "").toLowerCase().indexOf("ja") === 0) ? "ja" : "en";
  } catch (e) { /* keep en */ }
  function t(key, params) {
    var msg = (I18N[lang] && I18N[lang][key]) || I18N.en[key] || key;
    if (params) {
      Object.keys(params).forEach(function (p) {
        msg = msg.split("{" + p + "}").join(String(params[p]));
      });
    }
    return msg;
  }
  document.documentElement.lang = lang;
  var langBtn = document.getElementById("lang-toggle");
  function paintLang() {
    if (!langBtn) return;
    langBtn.textContent = lang.toUpperCase();
    langBtn.setAttribute("aria-label", t("switchLang"));
    langBtn.setAttribute("title", t("switchLang"));
  }
  function applyI18n() {
    document.documentElement.lang = lang;
    document.querySelectorAll("[data-i18n]").forEach(function (el) {
      el.textContent = t(el.getAttribute("data-i18n"));
    });
    document.querySelectorAll("[data-i18n-placeholder]").forEach(function (el) {
      el.setAttribute("placeholder", t(el.getAttribute("data-i18n-placeholder")));
    });
    document.querySelectorAll("[data-i18n-label]").forEach(function (el) {
      el.setAttribute("aria-label", t(el.getAttribute("data-i18n-label")));
      el.setAttribute("title", t(el.getAttribute("data-i18n-label")));
    });
    paintLang();
  }
  applyI18n();
  if (langBtn) {
    langBtn.addEventListener("click", function () {
      lang = lang === "ja" ? "en" : "ja";
      try { localStorage.setItem("takos-lang", lang); } catch (e) { /* ignore */ }
      applyI18n();
      paintUserChip();
      renderUsage();
      renderTrayHeader();
      repaintUploadEntries();
      render();
    });
  }

  // ---- Theme ----
  var SUN = ${JSON.stringify(svg(ICON_SUN, 18))};
  var MOON = ${JSON.stringify(svg(ICON_MOON, 18))};
  var themeBtn = document.getElementById("theme-toggle");
  function paintTheme() {
    themeBtn.innerHTML = document.documentElement.dataset.theme === "dark" ? SUN : MOON;
  }
  paintTheme();
  themeBtn.addEventListener("click", function () {
    var next = document.documentElement.dataset.theme === "dark" ? "light" : "dark";
    document.documentElement.dataset.theme = next;
    try { localStorage.setItem("takos-theme", next); } catch (e) { /* ignore */ }
    paintTheme();
  });

  // ---- State ----
  var state = {
    files: [],            // [{path,size,uploaded,etag}] relative to the drive root
    pending: [],
    cursor: null,
    truncated: false,
    nav: "files",        // files | recent
    path: "",            // current folder, "" or "a/b/"
    view: "list",
    sort: { key: "uploaded", dir: "desc" },
    query: "",
    loading: true,
    loadedOnce: false,
    loadingMore: false,
    failed: false,
    failStatus: null,
  };
  try {
    var storedView = localStorage.getItem("takos-storage-view");
    if (storedView === "grid" || storedView === "list") state.view = storedView;
  } catch (e) { /* keep list */ }

  var splashEl = document.getElementById("splash");
  var appEl = document.getElementById("app");
  var fabEl = document.getElementById("fab");
  var sideNavEl = document.getElementById("side-nav");
  var mainEl = document.getElementById("main");
  var tray = document.getElementById("tray");
  var rowsEl = document.getElementById("rows");
  var cardsEl = document.getElementById("cards");
  var listHeadEl = document.getElementById("list-head");
  var stateEl = document.getElementById("state");
  var crumbsEl = document.getElementById("crumbs");
  var toastEl = document.getElementById("toast");
  var searchInput = document.getElementById("q");
  var searchClearBtn = document.getElementById("q-clear");
  var refreshBtn = document.getElementById("refresh-btn");
  var brandLink = document.getElementById("brand-link");
  var bulkBarEl = document.getElementById("bulk-bar");
  var bulkCountEl = document.getElementById("bulk-count");
  var bulkMoveBtn = document.getElementById("bulk-move");
  var bulkDeleteBtn = document.getElementById("bulk-delete");
  var bulkClearBtn = document.getElementById("bulk-clear");
  var selectAllBtn = document.getElementById("select-all");
  var shortcutsBtn = document.getElementById("shortcuts-btn");
  var shortcutsDialog = document.getElementById("shortcuts-dialog");
  var CHECK_SVG = ${JSON.stringify(svg(ICON_CHECK, 13))};
  var currentVisible = [];
  var currentUserName = "";
  var folderBusy = false;
  var cleanupBusy = false;
  var cleanupTarget = null;
  var cleanupVerified = null;
  var cleanupOpener = null;
  var folderResultOpener = null;
  var shortcutsOpener = null;
  var actionEntries = null;
  var selectedPaths = Object.create(null);
  var lastSelectedIndex = -1;
  var bulkActionPlan = null;
  var dragItems = null;
  var activeDropTarget = null;

  // ---- URL state & history ----
  function normalizeUrlFolder(raw) {
    if (typeof raw !== "string") return "";
    var trimmed = raw.trim();
    if (!trimmed) return "";
    if (trimmed.charAt(0) === "/" || trimmed.indexOf("\\\\") >= 0 || /[\\u0000-\\u001f\\u007f]/.test(trimmed)) return "";
    var cleaned = trimmed.slice(-1) === "/" ? trimmed.slice(0, -1) : trimmed;
    var segments = cleaned.split("/");
    if (!segments.length) return "";
    for (var i = 0; i < segments.length; i++) {
      if (!segments[i] || segments[i] === "." || segments[i] === "..") return "";
    }
    return segments.join("/") + "/";
  }
  function readUrlState() {
    var search = (typeof location !== "undefined" && location && typeof location.search === "string") ? location.search : "";
    if (!search || typeof URLSearchParams !== "function") {
      return { nav: "files", path: "", query: "" };
    }
    var params;
    try { params = new URLSearchParams(search); } catch (e) { return { nav: "files", path: "", query: "" }; }
    var rawView = params.get("view");
    var nav = rawView === "recent" ? "recent" : "files";
    var path = nav === "files" ? normalizeUrlFolder(params.get("path") || "") : "";
    var query = (params.get("q") || "").trim();
    return { nav: nav, path: path, query: query };
  }
  function applyUrlState() {
    var parsed = readUrlState();
    state.nav = parsed.nav;
    state.path = parsed.path;
    state.query = parsed.query;
    if (searchInput) searchInput.value = parsed.query;
    if (state.nav === "recent" && !state.query) {
      state.sort = { key: "uploaded", dir: "desc" };
    }
  }
  function buildUrlSearch() {
    var parts = [];
    if (state.nav === "recent") {
      parts.push("view=recent");
    } else if (state.path) {
      parts.push("path=" + encodeURIComponent(state.path));
    }
    if (state.query) {
      parts.push("q=" + encodeURIComponent(state.query));
    }
    return parts.length ? "?" + parts.join("&") : "";
  }
  function syncUrl(mode) {
    if (typeof history === "undefined" || !history || typeof location === "undefined" || !location) return;
    var fn = mode === "replace" ? history.replaceState : history.pushState;
    if (typeof fn !== "function") return;
    var nextSearch = buildUrlSearch();
    var currentSearch = typeof location.search === "string" ? location.search : "";
    if (nextSearch === currentSearch) return;
    var pathname = typeof location.pathname === "string" && location.pathname ? location.pathname : "/";
    try {
      fn.call(history, null, "", pathname + nextSearch);
    } catch (e) { /* ignore restricted origins */ }
  }
  applyUrlState();

  // ---- Lazy grid thumbnails (strict blob URL lifecycle & bounds) ----
  var THUMB_MAX_BYTES = 4 * 1024 * 1024;
  var THUMB_MAX_CONCURRENCY = 3;
  var THUMB_MAX_ENTRIES = 48;
  var thumbUrls = Object.create(null);
  var thumbOrder = [];
  var thumbQueue = [];
  var thumbInFlight = 0;
  var thumbGeneration = 0;
  var thumbObserver = null;
  function isThumbEligible(item) {
    return Boolean(
      item &&
      item.type === "file" &&
      Object.prototype.hasOwnProperty.call(PREVIEW_IMAGE_EXT, extOf(item.name)) &&
      typeof item.size === "number" &&
      item.size > 0 &&
      item.size <= THUMB_MAX_BYTES
    );
  }
  function thumbKeyFor(item) {
    return item.path + "\\u0000" + (item.etag || "");
  }
  function revokeThumbKey(key) {
    if (!thumbUrls[key]) return;
    var url = thumbUrls[key];
    delete thumbUrls[key];
    var pos = thumbOrder.indexOf(key);
    if (pos >= 0) thumbOrder.splice(pos, 1);
    try { URL.revokeObjectURL(url); } catch (e) { /* ignore */ }
  }
  function clearThumbs(keepKeys) {
    if (thumbObserver && typeof thumbObserver.disconnect === "function") {
      thumbObserver.disconnect();
    }
    thumbObserver = null;
    thumbQueue = [];
    thumbGeneration += 1;
    var existing = thumbOrder.slice();
    existing.forEach(function (key) {
      if (!keepKeys || !keepKeys[key]) revokeThumbKey(key);
    });
  }
  function mountThumbImg(thumbEl, url, cacheKey) {
    if (!thumbEl || (typeof thumbEl.isConnected === "boolean" && !thumbEl.isConnected)) return;
    var existingImg = typeof thumbEl.querySelector === "function" ? thumbEl.querySelector(".card-thumb-img") : null;
    if (existingImg) return;
    var img = document.createElement("img");
    img.className = "card-thumb-img";
    img.alt = "";
    img.src = url;
    img.addEventListener("error", function () {
      if (thumbUrls[cacheKey] === url) revokeThumbKey(cacheKey);
      if (typeof img.remove === "function") img.remove();
    });
    thumbEl.appendChild(img);
  }
  function drainThumbQueue() {
    while (thumbInFlight < THUMB_MAX_CONCURRENCY && thumbQueue.length) {
      var task = thumbQueue.shift();
      if (!task || task.gen !== thumbGeneration) continue;
      if (typeof task.el.isConnected === "boolean" && !task.el.isConnected) continue;
      if (thumbUrls[task.cacheKey]) {
        mountThumbImg(task.el, thumbUrls[task.cacheKey], task.cacheKey);
        continue;
      }
      (function (job) {
        thumbInFlight += 1;
        function isCurrentThumb() {
          return job.gen === thumbGeneration && (typeof job.el.isConnected !== "boolean" || job.el.isConnected);
        }
        api(fileUrl(job.path), null, isCurrentThumb).then(function (r) {
          if (!isCurrentThumb() || !r || !r.ok) return null;
          return r.blob();
        }).then(function (blob) {
          if (!blob || !isCurrentThumb()) return;
          if (thumbUrls[job.cacheKey]) {
            mountThumbImg(job.el, thumbUrls[job.cacheKey], job.cacheKey);
            return;
          }
          while (thumbOrder.length >= THUMB_MAX_ENTRIES) {
            revokeThumbKey(thumbOrder[0]);
          }
          var url = URL.createObjectURL(blob);
          thumbUrls[job.cacheKey] = url;
          thumbOrder.push(job.cacheKey);
          mountThumbImg(job.el, url, job.cacheKey);
        }).catch(function () {
          /* keep icon fallback */
        }).finally(function () {
          thumbInFlight = Math.max(0, thumbInFlight - 1);
          drainThumbQueue();
        });
      })(task);
    }
  }
  function observeGridThumbs(entries) {
    if (!entries.length) return;
    var gen = thumbGeneration;
    var pending = [];
    entries.forEach(function (entry) {
      if (thumbUrls[entry.cacheKey]) {
        mountThumbImg(entry.el, thumbUrls[entry.cacheKey], entry.cacheKey);
      } else {
        pending.push(entry);
      }
    });
    if (!pending.length || typeof IntersectionObserver !== "function") return;
    var byEl = [];
    thumbObserver = new IntersectionObserver(function (obsEntries) {
      if (gen !== thumbGeneration) return;
      obsEntries.forEach(function (obsEntry) {
        if (!obsEntry.isIntersecting) return;
        if (thumbObserver && typeof thumbObserver.unobserve === "function") {
          thumbObserver.unobserve(obsEntry.target);
        }
        for (var i = 0; i < byEl.length; i++) {
          if (byEl[i].el === obsEntry.target && !byEl[i].queued) {
            byEl[i].queued = true;
            thumbQueue.push({ el: byEl[i].el, path: byEl[i].path, cacheKey: byEl[i].cacheKey, gen: gen });
            break;
          }
        }
      });
      drainThumbQueue();
    }, { root: mainEl || null, rootMargin: "120px" });
    pending.forEach(function (entry) {
      byEl.push({ el: entry.el, path: entry.path, cacheKey: entry.cacheKey, queued: false });
      thumbObserver.observe(entry.el);
    });
  }
  function closeDialogsForNavigation() {
    [nameDialog, moveDialog, deleteDialog, cleanupDialog, folderResultDialog, shortcutsDialog].forEach(function (dlg) {
      if (dlg && dlg.open && typeof dlg.close === "function") {
        if (dlg === nameDialog) nameOpener = null;
        else if (dlg === moveDialog) { moveOpener = null; bulkActionPlan = null; }
        else if (dlg === deleteDialog) { deleteOpener = null; bulkActionPlan = null; }
        else if (dlg === cleanupDialog) { cleanupOpener = null; cleanupTarget = null; cleanupVerified = null; }
        else if (dlg === folderResultDialog) folderResultOpener = null;
        else if (dlg === shortcutsDialog) shortcutsOpener = null;
        dlg.close();
      }
    });
  }
  window.addEventListener("pagehide", function () { clearThumbs(null); });
  window.addEventListener("popstate", function () {
    clearTimeout(searchTimer);
    closeMenus(false);
    closePreview(false);
    closeDialogsForNavigation();
    clearSelection(false);
    applyUrlState();
    render();
  });

  // ---- Selection ----
  function selectedVisibleItems() {
    return currentVisible.filter(function (item) { return Boolean(selectedPaths[item.path]); });
  }
  function selectedCount() {
    return selectedVisibleItems().length;
  }
  function pruneSelection(items) {
    var allowed = Object.create(null);
    items.forEach(function (item) { allowed[item.path] = true; });
    Object.keys(selectedPaths).forEach(function (path) {
      if (!allowed[path]) delete selectedPaths[path];
    });
  }
  function clearSelection(syncUi) {
    var focusInBulk = Boolean(
      syncUi &&
      bulkBarEl &&
      typeof bulkBarEl.contains === "function" &&
      document.activeElement &&
      bulkBarEl.contains(document.activeElement)
    );
    selectedPaths = Object.create(null);
    lastSelectedIndex = -1;
    if (syncUi) {
      syncSelectionUi();
      if (focusInBulk) {
        if (isUsableFocusTarget(selectAllBtn)) {
          selectAllBtn.focus();
          if (document.activeElement === selectAllBtn) return;
        }
        if (mainEl && typeof mainEl.focus === "function") mainEl.focus();
      }
    }
  }
  function syncSelectionUi() {
    var selected = selectedVisibleItems();
    var count = selected.length;
    var total = currentVisible.length;
    var busy = state.loading || state.failed || folderBusy || cleanupBusy;
    if (bulkBarEl) bulkBarEl.hidden = count === 0 || state.loading || state.failed;
    if (bulkCountEl) bulkCountEl.textContent = count ? t("bulkSelected", { count: count }) : "";
    if (bulkMoveBtn) bulkMoveBtn.disabled = busy || count === 0;
    if (bulkDeleteBtn) bulkDeleteBtn.disabled = busy || count === 0;
    if (bulkClearBtn) bulkClearBtn.disabled = count === 0;
    if (selectAllBtn) {
      var allSelected = total > 0 && count === total;
      selectAllBtn.setAttribute("aria-checked", count === 0 ? "false" : (allSelected ? "true" : "mixed"));
      var allLabel = t(allSelected ? "deselectAll" : "selectAll");
      selectAllBtn.setAttribute("aria-label", allLabel);
      selectAllBtn.setAttribute("title", allLabel);
      selectAllBtn.disabled = total === 0 || busy;
    }
    var container = state.view === "list" ? rowsEl : cardsEl;
    if (container && typeof container.querySelectorAll === "function") {
      container.querySelectorAll(".select-check[data-select]").forEach(function (btn) {
        var idx = Number(btn.getAttribute("data-select"));
        var item = currentVisible[idx];
        var isSelected = Boolean(item && selectedPaths[item.path]);
        btn.setAttribute("aria-checked", String(isSelected));
        var parent = btn.closest ? btn.closest(".row, .card") : null;
        if (parent && parent.classList) {
          if (isSelected) parent.classList.add("selected");
          else parent.classList.remove("selected");
        }
      });
    }
  }

  function paintUserChip() {
    if (!currentUserName) return;
    var chip = document.getElementById("user-chip");
    if (!chip) return;
    var chipLabel = t("signedInAs", { name: currentUserName });
    chip.title = chipLabel;
    chip.setAttribute("aria-label", chipLabel);
  }

  // ---- Helpers ----
  function esc(s) { var d = document.createElement("div"); d.textContent = s == null ? "" : s; return d.innerHTML.replaceAll('"', "&quot;").replaceAll("'", "&#39;"); }
  function relTime(s) {
    var time = Date.parse(s); if (!time) return "";
    var diff = (Date.now() - time) / 1000;
    if (diff < 60) return t("justNow");
    if (diff < 3600) return t("minAgo", { n: Math.floor(diff / 60) });
    if (diff < 86400) return t("hourAgo", { n: Math.floor(diff / 3600) });
    if (diff < 604800) return t("dayAgo", { n: Math.floor(diff / 86400) });
    return new Date(time).toLocaleDateString(lang === "ja" ? "ja-JP" : undefined, { year: "numeric", month: "short", day: "numeric" });
  }
  function fmtBytes(n) {
    if (typeof n !== "number" || !isFinite(n)) return "";
    if (n < 1024) return n + " B";
    var units = ["KB", "MB", "GB", "TB"], v = n;
    for (var i = 0; i < units.length; i++) {
      v = v / 1024;
      if (v < 1024 || i === units.length - 1) return (v >= 100 ? Math.round(v) : v.toFixed(1)) + " " + units[i];
    }
  }
  var EXT_KIND = Object.assign(Object.create(null), {
    png: "image", jpg: "image", jpeg: "image", gif: "image", webp: "image", svg: "image", avif: "image", ico: "image",
    mp4: "video", webm: "video", mov: "video", mkv: "video",
    mp3: "audio", wav: "audio", ogg: "audio", flac: "audio", m4a: "audio",
    txt: "text", md: "text", json: "text", js: "text", ts: "text", css: "text", html: "text",
    csv: "text", log: "text", yaml: "text", yml: "text", toml: "text", xml: "text", tf: "text",
    pdf: "pdf", zip: "archive", gz: "archive", tar: "archive", "7z": "archive", rar: "archive",
  });
  var KIND_ACCENT = {
    folder: "#7c3aed", image: "#dc2626", video: "#db2777", audio: "#ea580c",
    text: "#2563eb", pdf: "#b91c1c", archive: "#a16207", file: "#5f6368",
  };
  var KIND_ICON = {
    folder: ${JSON.stringify(ICON_FOLDER)},
    image: '<rect x="3" y="3" width="18" height="18" rx="2"/><circle cx="9" cy="9" r="2"/><path d="m21 15-3.1-3.1a2 2 0 0 0-2.8 0L6 21"/>',
    video: '<path d="m10 8 6 4-6 4Z"/><rect x="2" y="4" width="20" height="16" rx="2"/>',
    audio: '<path d="M9 18V5l12-2v13"/><circle cx="6" cy="18" r="3"/><circle cx="18" cy="16" r="3"/>',
    text: ${JSON.stringify(ICON_FILE + '<path d="M9 13h6"/><path d="M9 17h6"/>')},
    pdf: ${JSON.stringify(ICON_FILE)},
    archive: '<rect x="3" y="3" width="18" height="18" rx="2"/><path d="M12 3v18"/><path d="M12 7h2M10 5h2M12 11h2M10 9h2"/>',
    file: ${JSON.stringify(ICON_FILE)},
  };
  var PREVIEW_IMAGE_EXT = Object.assign(Object.create(null), {
    png: 1, jpg: 1, jpeg: 1, gif: 1, webp: 1, avif: 1, ico: 1,
  });
  var PREVIEW_AUDIO_EXT = Object.assign(Object.create(null), {
    mp3: "audio/mpeg", wav: "audio/wav", ogg: "audio/ogg", flac: "audio/flac", m4a: "audio/mp4",
  });
  var PREVIEW_VIDEO_EXT = Object.assign(Object.create(null), {
    mp4: "video/mp4", webm: "video/webm", mov: "video/quicktime",
  });
  function extOf(name) {
    var dot = name.lastIndexOf(".");
    return dot < 0 ? "" : name.slice(dot + 1).toLowerCase();
  }
  function kindOf(name) {
    var ext = extOf(name);
    if (!ext) return "file";
    return EXT_KIND[ext] || "file";
  }
  function typeIcon(kind, size) {
    return '<span class="type-icon" style="background:' + (KIND_ACCENT[kind] || KIND_ACCENT.file) + '">' +
      '<svg viewBox="0 0 24 24" width="' + size + '" height="' + size + '" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + (KIND_ICON[kind] || KIND_ICON.file) + "</svg></span>";
  }
  var toastTimer;
  function toast(msg) {
    toastEl.textContent = msg;
    toastEl.classList.add("show");
    clearTimeout(toastTimer);
    toastTimer = setTimeout(function () { toastEl.classList.remove("show"); }, 4000);
  }
  function redirectToLogin() {
    document.getElementById("splash-text").textContent = t("signinRedirect");
    location.href = "/api/auth/login?return_to=" + encodeURIComponent(location.pathname + location.search);
  }
  function api(path, init, isCurrent) {
    init = init || {};
    init.credentials = "same-origin";
    return fetch(path, init).then(function (r) {
      if (r.status === 401 && (!isCurrent || isCurrent())) { redirectToLogin(); return new Promise(function () {}); }
      return r;
    });
  }
  function fileUrl(path) {
    return "/api/drive/file/" + encodeURIComponent(path);
  }
  function checkMutationResponse(response) {
    if (!response.ok) {
      var error = new Error("http " + response.status);
      error.status = response.status;
      throw error;
    }
    return response;
  }
  function mutationFailed(error) {
    toast(t(error && (error.status === 412 || error.status === 409) ? "errConflict" : "errAction"));
    load();
  }
  function folderSnapshot(item) {
    if (folderBusy || state.loading || state.failed || state.truncated) return null;
    var entries = state.files.filter(function (file) { return file.path.indexOf(item.path) === 0; });
    if (!entries.length || entries.length > ${MAX_FOLDER_OBJECTS} || entries.some(function (file) { return !file.etag; })) return null;
    return entries.map(function (file) { return { path: file.path, etag: file.etag }; });
  }
  function folderUnavailable() {
    toast(t("folderUnavailable", { count: ${MAX_FOLDER_OBJECTS}, size: fmtBytes(${MAX_FOLDER_TOTAL_BYTES}) }));
  }
  function folderResult(data, unknown, cleanup) {
    var completed = data && Array.isArray(data.completed) ? data.completed : [];
    var remaining = data && Array.isArray(data.remaining) ? data.remaining : [];
    document.getElementById("folder-result-title").textContent = t(cleanup ? "cleanupResultTitle" : "folderResultTitle");
    document.getElementById("folder-result-message").textContent = t(cleanup === "operator" ? "cleanupOperator" : cleanup ? "cleanupUnknown" : unknown ? "folderUnknown" : "folderIncomplete");
    // Paths are user-controlled. Display text only, including uncertain paths;
    // never turn server error details into markup or an automatic retry.
    document.getElementById("folder-result-paths").textContent =
      t("folderCompleted", { count: completed.length }) + "\\n" + completed.join("\\n") +
      "\\n\\n" + t("folderRemaining") + "\\n" + remaining.join("\\n");
    folderResultOpener = document.activeElement;
    document.getElementById("folder-result-dialog").showModal();
  }
  function bulkResult(completed, remaining, unknown) {
    document.getElementById("folder-result-title").textContent = t("bulkResultTitle");
    document.getElementById("folder-result-message").textContent = t(unknown ? "bulkUnknown" : "bulkIncomplete");
    document.getElementById("folder-result-paths").textContent =
      t("folderCompleted", { count: completed.length }) + "\\n" + completed.join("\\n") +
      "\\n\\n" + t("folderRemaining") + "\\n" + remaining.join("\\n");
    folderResultOpener = document.activeElement;
    document.getElementById("folder-result-dialog").showModal();
  }
  function buildBulkPlan(items) {
    if (folderBusy || cleanupBusy || state.loading || state.failed || !items || !items.length) return null;
    var plan = [];
    for (var i = 0; i < items.length; i++) {
      var item = items[i];
      if (item.type === "folder") {
        var entries = folderSnapshot(item);
        if (!entries) {
          folderUnavailable();
          return null;
        }
        plan.push({ item: item, entries: entries });
      } else {
        if (!item.etag) {
          toast(t("errRevision"));
          return null;
        }
        plan.push({ item: item, entries: null });
      }
    }
    return plan;
  }
  function runBulkOperation(operation, plan, destination) {
    if (folderBusy || cleanupBusy || !plan || !plan.length) return;
    folderBusy = true;
    renderPending();
    syncSelectionUi();
    var progress = document.getElementById("folder-progress");
    var total = plan.length;
    var completed = [];
    var failed = [];
    var remaining = [];
    var uncertain = false;
    function showStepProgress(doneCount) {
      progress.textContent = t(operation === "move" ? "bulkWorkingMove" : "bulkWorkingDelete", { done: doneCount, total: total });
      progress.hidden = false;
      progress.classList.add("show");
    }
    showStepProgress(0);
    function collectRest(startIdx) {
      for (var j = startIdx; j < plan.length; j++) {
        var restStep = plan[j];
        if (restStep.entries) {
          restStep.entries.forEach(function (entry) { remaining.push(entry.path); });
        } else {
          remaining.push(restStep.item.path);
        }
      }
    }
    function runStep(index) {
      if (index >= plan.length) return Promise.resolve();
      showStepProgress(index);
      var step = plan[index];
      var item = step.item;
      if (item.type === "folder") {
        var folderInput = { operation: operation === "move" ? "rename" : "delete", source_path: item.path, entries: step.entries };
        if (operation === "move") folderInput.destination_path = destination + item.name + "/";
        return api("/api/drive/folder", {
          method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(folderInput),
        }).then(function (response) {
          return response.json().then(function (data) {
            if (response.ok && data && data.ok === true && Array.isArray(data.completed) && data.completed.length === step.entries.length) {
              completed.push(item.path);
              return runStep(index + 1);
            }
            if (data && data.error === "folder_operation_incomplete") {
              if (Array.isArray(data.completed)) data.completed.forEach(function (p) { completed.push(p); });
              if (Array.isArray(data.remaining)) data.remaining.forEach(function (p) { remaining.push(p); });
              if (data.outcome_uncertain) uncertain = true;
              collectRest(index + 1);
              return;
            }
            if (response.status === 404 || response.status === 409 || response.status === 412 || response.status === 413) {
              failed.push(item.path);
              return runStep(index + 1);
            }
            uncertain = true;
            collectRest(index);
          });
        }).catch(function () {
          uncertain = true;
          collectRest(index);
        });
      }
      var reqPromise = operation === "move"
        ? api("/api/drive/move", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({
            source_path: item.path,
            destination_path: destination + item.name,
            source_etag: item.etag,
          }),
        })
        : api(fileUrl(item.path), {
          method: "DELETE",
          headers: { "if-match": item.etag },
        });
      return reqPromise.then(function (response) {
        if (response.ok) {
          completed.push(item.path);
          return runStep(index + 1);
        }
        if (response.status === 404 || response.status === 409 || response.status === 412 || response.status === 413) {
          failed.push(item.path);
          return runStep(index + 1);
        }
        uncertain = true;
        collectRest(index);
      }).catch(function () {
        uncertain = true;
        collectRest(index);
      });
    }
    runStep(0).finally(function () {
      folderBusy = false;
      progress.classList.remove("show");
      progress.hidden = true;
      clearSelection(false);
      if (failed.length === 0 && remaining.length === 0 && !uncertain) {
        var bulkDoneKey = operation === "move"
          ? (completed.length === 1 ? "bulkMovedOne" : "bulkMoved")
          : (completed.length === 1 ? "bulkDeletedOne" : "bulkDeleted");
        toast(t(bulkDoneKey, { count: completed.length }));
      } else {
        bulkResult(completed, failed.concat(remaining), uncertain);
      }
      load();
    });
  }
  function runFolderOperation(operation, item, destination) {
    if (folderBusy || cleanupBusy || !actionEntries) return;
    var entries = actionEntries.map(function (entry) { return { path: entry.path, etag: entry.etag }; });
    actionEntries = null;
    folderBusy = true;
    renderPending();
    var progress = document.getElementById("folder-progress");
    progress.textContent = t("folderWorking");
    progress.hidden = false;
    progress.classList.add("show");
    var input = { operation: operation, source_path: item.path, entries: entries };
    if (destination) input.destination_path = destination;
    api("/api/drive/folder", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(input),
    }).then(function (response) {
      return response.json().then(function (data) {
        if (response.ok && data.ok === true && Array.isArray(data.completed) && data.completed.length === entries.length) {
          toast(t("folderDone", { count: data.completed.length }));
        } else if (data.error === "folder_operation_incomplete") {
          folderResult(data, !!data.outcome_uncertain);
        } else if (response.status === 409 || response.status === 412) {
          toast(t("errConflict"));
        } else {
          folderResult(null, true);
        }
      });
    }).catch(function () {
      folderResult(null, true);
    }).finally(function () {
      folderBusy = false;
      progress.classList.remove("show");
      progress.hidden = true;
      load();
    });
  }

  // ---- Session boot ----
  function setSplash(titleKey, bodyKey, opts) {
    opts = opts || {};
    var statusEl = document.getElementById("splash-status");
    if (statusEl) {
      statusEl.setAttribute("role", opts.alert ? "alert" : "status");
      statusEl.setAttribute("aria-live", opts.alert ? "assertive" : "polite");
    }
    var textEl = document.getElementById("splash-text");
    if (textEl) {
      textEl.textContent = t(titleKey);
    }
    var bodyEl = document.getElementById("splash-body");
    if (bodyEl) {
      bodyEl.textContent = bodyKey ? t(bodyKey) : "";
      bodyEl.hidden = !bodyKey;
    }
    var actionsEl = document.getElementById("splash-actions");
    var retryEl = document.getElementById("splash-retry");
    var logoutEl = document.getElementById("splash-logout");
    if (retryEl) retryEl.hidden = !opts.retry;
    if (logoutEl) logoutEl.hidden = !opts.logout;
    if (actionsEl) actionsEl.hidden = !(opts.retry || opts.logout);
  }
  function performLogout(btn) {
    if (btn) btn.disabled = true;
    api("/api/auth/logout", { method: "POST" }).then(function (r) {
      if (!r.ok) throw new Error("http " + r.status);
      location.reload();
    }).catch(function () {
      if (btn) btn.disabled = false;
      toast(t("errAction"));
    });
  }
  function boot() {
    setSplash("loading", null);
    api("/api/auth/me").then(function (r) {
      if (r.status === 503) {
        setSplash("authBroken", null, { alert: true });
        var broken = new Error("auth_misconfigured");
        broken.handled = true;
        throw broken;
      }
      if (r.status === 403) {
        setSplash("authDenied", "authDeniedBody", { alert: true, logout: true });
        var denied = new Error("auth_denied");
        denied.handled = true;
        throw denied;
      }
      if (!r.ok) throw new Error("http " + r.status);
      return r.json();
    }).then(function (me) {
      splashEl.hidden = true;
      appEl.hidden = false;
      fabEl.hidden = false;
      if (me && me.required) {
        var name = me.name || me.sub || "";
        currentUserName = name;
        document.getElementById("user-chip").hidden = false;
        document.getElementById("user-name").textContent = name;
        document.getElementById("user-avatar").textContent = (name || "?").slice(0, 1).toUpperCase();
        paintUserChip();
        document.getElementById("logout").hidden = false;
      }
      load();
    }).catch(function (err) {
      if (!err || !err.handled) setSplash("errBoot", "errBootBody", { alert: true, retry: true });
      /* splash keeps the error text */
    });
  }
  var logoutBtn = document.getElementById("logout");
  logoutBtn.addEventListener("click", function () { performLogout(logoutBtn); });
  var splashRetryBtn = document.getElementById("splash-retry");
  if (splashRetryBtn) splashRetryBtn.addEventListener("click", function () { boot(); });
  var splashLogoutBtn = document.getElementById("splash-logout");
  if (splashLogoutBtn) splashLogoutBtn.addEventListener("click", function () { performLogout(splashLogoutBtn); });

  // ---- Listing / tree ----
  var listRequest = 0;
  var listCursors = [];
  function mergeByPath(previous, next) {
    var byPath = Object.create(null);
    previous.concat(next).forEach(function (item) { byPath[item.path] = item; });
    return Object.keys(byPath).map(function (path) { return byPath[path]; });
  }
  function load(more) {
    var append = more === true;
    if (append && (state.loading || state.failed || !state.cursor)) return;
    var cursor = append ? state.cursor : null;
    var previousFiles = append ? state.files.slice() : [];
    var previousPending = append ? state.pending.slice() : [];
    if (!append) listCursors = [];
    var request = ++listRequest;
    function isCurrent() { return request === listRequest; }
    state.loading = true;
    state.loadingMore = append;
    state.failed = false;
    state.failStatus = null;
    render();
    api("/api/drive/list" + (cursor ? "?cursor=" + encodeURIComponent(cursor) : ""), null, isCurrent).then(function (r) {
      if (!isCurrent()) return;
      if (!r.ok) {
        var httpErr = new Error("http " + r.status);
        httpErr.status = r.status;
        throw httpErr;
      }
      return r.json();
    }).then(function (data) {
      if (!isCurrent()) return;
      var next = data && data.cursor;
      if (data && data.truncated && (typeof next !== "string" || !next || next.length > 4096 || listCursors.indexOf(next) !== -1)) throw new Error("invalid_list_cursor");
      if (data && data.truncated) listCursors.push(next);
      var files = (data && data.files) || [];
      var pending = (data && data.pending_deletions) || [];
      var newFiles = Object.create(null), newPending = Object.create(null);
      files.forEach(function (file) { newFiles[file.path] = true; });
      pending.forEach(function (entry) { newPending[entry.path] = true; });
      state.files = mergeByPath(previousFiles, files).filter(function (file) { return !newPending[file.path]; });
      state.pending = mergeByPath(previousPending, pending).filter(function (entry) { return !newFiles[entry.path]; });
      state.truncated = !!(data && data.truncated);
      state.cursor = state.truncated ? next : null;
      state.loading = false;
      state.loadingMore = false;
      state.loadedOnce = true;
      renderUsage();
      render();
    }).catch(function (error) {
      if (!isCurrent()) return;
      state.loading = false;
      state.loadingMore = false;
      state.failed = true;
      state.failStatus = error && error.status ? error.status : null;
      render();
    });
  }
  document.getElementById("load-more").addEventListener("click", function () { load(true); });
  var searchLoadMoreBtn = document.getElementById("search-load-more");
  if (searchLoadMoreBtn) {
    searchLoadMoreBtn.addEventListener("click", function () { load(true); });
  }
  if (refreshBtn) {
    refreshBtn.addEventListener("click", function () {
      if (!folderBusy && !cleanupBusy) load();
    });
  }

  function renderPending() {
    var panel = document.getElementById("pending-deletions");
    var list = document.getElementById("pending-list");
    panel.hidden = state.pending.length === 0;
    list.replaceChildren();
    state.pending.forEach(function (entry) {
      var row = document.createElement("li");
      var path = document.createElement("span");
      path.className = "pending-path";
      path.textContent = entry.path;
      var button = document.createElement("button");
      button.type = "button";
      button.className = "btn";
      button.textContent = t("cleanupReview");
      button.disabled = !entry.cleanup_revision || state.loading || state.failed || folderBusy || cleanupBusy;
      if (!entry.cleanup_revision) button.title = t("cleanupOperator");
      button.addEventListener("click", function () {
        if (button.disabled || state.loading || state.failed || folderBusy || cleanupBusy) return;
        // Keep the selected revision even when a list read completes while
        // this confirmation remains open.
        var target = { path: entry.path, cleanup_revision: entry.cleanup_revision };
        cleanupTarget = target;
        cleanupVerified = null;
        cleanupOpener = button;
        var dialog = document.getElementById("cleanup-dialog");
        var confirm = document.getElementById("cleanup-confirm");
        var body = document.getElementById("cleanup-body");
        confirm.disabled = true;
        body.textContent = t("cleanupChecking");
        dialog.showModal();
        function isCurrentReview() { return cleanupTarget === target && dialog.open; }
        api("/api/drive/cleanup?path=" + encodeURIComponent(target.path) + "&cleanup_revision=" + encodeURIComponent(target.cleanup_revision), null, isCurrentReview).then(function (response) {
          if (!isCurrentReview()) return;
          return response.json().then(function (data) {
            if (!isCurrentReview()) return;
            if (response.ok && data.recoverable === true && data.path === target.path && data.cleanup_revision === target.cleanup_revision) {
              cleanupVerified = target;
              body.textContent = t("cleanupBody", { name: target.path });
              confirm.disabled = false;
            } else {
              body.textContent = t(data.error === "cleanup_requires_operator_review" ? "cleanupOperator" : "cleanupCheckFailed");
            }
          });
        }).catch(function () {
          if (isCurrentReview()) body.textContent = t("cleanupCheckFailed");
        });
      });
      row.append(path, button);
      list.appendChild(row);
    });
    var more = document.getElementById("load-more");
    more.hidden = !state.truncated;
    more.disabled = state.loading || state.failed || folderBusy || cleanupBusy;
    more.textContent = state.loading && state.loadingMore ? t("loading") : t("loadMore");
    var searchNotice = document.getElementById("search-truncated");
    if (searchNotice) searchNotice.hidden = !(state.query && state.truncated && !state.failed);
    if (searchLoadMoreBtn) {
      searchLoadMoreBtn.disabled = state.loading || state.failed || folderBusy || cleanupBusy;
      searchLoadMoreBtn.textContent = state.loading && state.loadingMore ? t("loading") : t("loadMore");
    }
    if (refreshBtn) {
      refreshBtn.disabled = state.loading || folderBusy || cleanupBusy;
      if (state.loading) refreshBtn.classList.add("spinning");
      else refreshBtn.classList.remove("spinning");
    }
    if (mainEl) mainEl.setAttribute("aria-busy", state.loading ? "true" : "false");
    syncSelectionUi();
  }
  document.getElementById("cleanup-confirm").addEventListener("click", function () {
    var target = cleanupTarget;
    if (!target || cleanupVerified !== target || !document.getElementById("cleanup-dialog").open || cleanupBusy || folderBusy) return;
    cleanupTarget = null;
    cleanupVerified = null;
    document.getElementById("cleanup-dialog").close();
    cleanupBusy = true;
    renderPending();
    var progress = document.getElementById("folder-progress");
    progress.textContent = t("cleanupWorking");
    progress.hidden = false;
    progress.classList.add("show");
    api("/api/drive/cleanup", {
      method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(target),
    }).then(function (response) {
      return response.json().then(function (data) {
        if (response.ok && data.ok === true && data.path === target.path) toast(t("cleanupDone"));
        else if (data.error === "cleanup_requires_operator_review") folderResult({ remaining: [target.path] }, true, "operator");
        else if (response.status === 404 || response.status === 409 || response.status === 412) toast(t("cleanupChanged"));
        else folderResult({ remaining: [target.path] }, true, "cleanup");
      });
    }).catch(function () {
      folderResult({ remaining: [target.path] }, true, "cleanup");
    }).finally(function () {
      cleanupBusy = false;
      progress.classList.remove("show");
      progress.hidden = true;
      load();
    });
  });
  function renderUsage() {
    var total = 0, count = 0;
    state.files.forEach(function (f) {
      if (f.path.slice(-1) === "/") return; // folder markers aren't files
      total += f.size || 0;
      count += 1;
    });
    var summary = t(count === 1 ? "usageOne" : "usage", { count: count, size: fmtBytes(total) || "0 B" });
    document.getElementById("usage-text").textContent = summary;
    document.getElementById("usage-truncated").hidden = !state.truncated;
    var mobileUsage = document.getElementById("mobile-usage-text");
    if (mobileUsage) mobileUsage.textContent = summary;
    var mobileTruncated = document.getElementById("mobile-usage-truncated");
    if (mobileTruncated) mobileTruncated.hidden = !state.truncated;
  }

  // Items for the current view. Each item:
  //   {type:"folder"|"file", name, path, size, uploaded, count, sub}
  function visibleItems() {
    var items = [];
    if (state.query) {
      var q = state.query.toLowerCase();
      state.files.forEach(function (f) {
        if (!f.path || f.path.slice(-1) === "/") return;
        var name = f.path.slice(f.path.lastIndexOf("/") + 1);
        if (name.toLowerCase().indexOf(q) < 0) return;
        items.push({ type: "file", name: name, path: f.path, size: f.size, uploaded: f.uploaded, etag: f.etag, sub: f.path.slice(0, f.path.lastIndexOf("/") + 1) });
      });
    } else if (state.nav === "recent") {
      state.files.forEach(function (f) {
        if (!f.path || f.path.slice(-1) === "/") return;
        var name = f.path.slice(f.path.lastIndexOf("/") + 1);
        items.push({ type: "file", name: name, path: f.path, size: f.size, uploaded: f.uploaded, etag: f.etag, sub: f.path.slice(0, f.path.lastIndexOf("/") + 1) });
      });
      items.sort(function (a, b) { return (Date.parse(b.uploaded) || 0) - (Date.parse(a.uploaded) || 0); });
      items = items.slice(0, 50);
    } else {
      var base = state.path;
      var folders = {};
      state.files.forEach(function (f) {
        if (f.path.indexOf(base) !== 0) return;
        var rest = f.path.slice(base.length);
        if (!rest) return; // marker for this folder itself
        var slash = rest.indexOf("/");
        if (slash < 0) {
          items.push({ type: "file", name: rest, path: f.path, size: f.size, uploaded: f.uploaded, etag: f.etag });
        } else {
          var name = rest.slice(0, slash);
          var folder = folders[name];
          if (!folder) folder = folders[name] = { type: "folder", name: name, path: base + name + "/", size: 0, count: 0, uploaded: "", etag: null };
          if (rest.length > slash + 1) { folder.count += 1; folder.size += f.size || 0; }
          else folder.etag = f.etag;
          if (!folder.uploaded || Date.parse(f.uploaded) > Date.parse(folder.uploaded)) folder.uploaded = f.uploaded;
        }
      });
      items = Object.keys(folders).map(function (k) { return folders[k]; }).concat(items);
    }
    var key = state.sort.key, dir = state.sort.dir === "asc" ? 1 : -1;
    items.sort(function (a, b) {
      if (a.type !== b.type) return a.type === "folder" ? -1 : 1; // folders first
      if (key === "name") return a.name.localeCompare(b.name, lang === "ja" ? "ja" : undefined) * dir;
      if (key === "size") return ((a.size || 0) - (b.size || 0)) * dir;
      return ((Date.parse(a.uploaded) || 0) - (Date.parse(b.uploaded) || 0)) * dir;
    });
    return items;
  }

  // ---- Rendering ----
  function updateTitle() {
    var appName = t("appName");
    var screen;
    if (state.query) {
      screen = state.query + " — " + t("headingResults");
    } else if (state.nav === "recent") {
      screen = t("headingRecent");
    } else if (state.path) {
      var trimmed = state.path.slice(0, -1);
      screen = trimmed.slice(trimmed.lastIndexOf("/") + 1) || t("home");
    } else {
      screen = t("home");
    }
    document.title = screen + " — " + appName;
  }
  function renderCrumbs(resultCount) {
    crumbsEl.innerHTML = "";
    if (state.query) {
      var label = !state.loading && !state.failed && typeof resultCount === "number"
        ? t("headingResultsCount", { count: resultCount })
        : t("headingResults");
      crumbsEl.innerHTML = '<h1 class="crumb crumb-heading" aria-current="page">' + esc(label) + "</h1>";
      return;
    }
    if (state.nav === "recent") {
      crumbsEl.innerHTML = '<h1 class="crumb crumb-heading" aria-current="page">' + esc(t("headingRecent")) + "</h1>";
      return;
    }
    var parts = state.path ? state.path.slice(0, -1).split("/") : [];
    var frag = document.createDocumentFragment();
    if (!parts.length) {
      var rootHeading = document.createElement("h1");
      rootHeading.className = "crumb crumb-heading";
      rootHeading.setAttribute("aria-current", "page");
      rootHeading.textContent = t("home");
      frag.appendChild(rootHeading);
      crumbsEl.appendChild(frag);
      return;
    }
    var home = document.createElement("button");
    home.type = "button"; home.className = "crumb"; home.textContent = t("home");
    home.setAttribute("data-folder-path", "");
    home.addEventListener("click", function () {
      clearSelection(false);
      state.path = "";
      syncUrl("push");
      render();
      if (mainEl && typeof mainEl.focus === "function") mainEl.focus();
    });
    frag.appendChild(home);
    var acc = "";
    parts.forEach(function (part, i) {
      acc += part + "/";
      var target = acc;
      var sep = document.createElement("span");
      sep.className = "crumb-sep"; sep.setAttribute("aria-hidden", "true"); sep.textContent = "›";
      frag.appendChild(sep);
      if (i === parts.length - 1) {
        var current = document.createElement("h1");
        current.className = "crumb crumb-heading";
        current.setAttribute("aria-current", "page");
        current.textContent = part;
        frag.appendChild(current);
      } else {
        var btn = document.createElement("button");
        btn.type = "button"; btn.className = "crumb"; btn.textContent = part;
        btn.setAttribute("data-folder-path", target);
        btn.addEventListener("click", function () {
          clearSelection(false);
          state.path = target;
          syncUrl("push");
          render();
          if (mainEl && typeof mainEl.focus === "function") mainEl.focus();
        });
        frag.appendChild(btn);
      }
    });
    crumbsEl.appendChild(frag);
    if (typeof crumbsEl.scrollWidth === "number") crumbsEl.scrollLeft = crumbsEl.scrollWidth;
  }
  function renderSkeleton(isList) {
    stateEl.classList.add("is-skeleton");
    var html = '<span class="sr-only" role="status">' + esc(t("loading")) + "</span>";
    if (isList) {
      html += '<div class="skel-rows" aria-hidden="true">';
      [56, 42, 64, 48, 36, 52].forEach(function (pct) {
        html += '<div class="skel-row"><span class="skel-box" style="width:26px;height:26px;border-radius:7px;flex-shrink:0"></span><span class="skel-box" style="height:14px;width:' + pct + '%"></span></div>';
      });
      html += "</div>";
    } else {
      html += '<div class="skel-cards" aria-hidden="true">';
      for (var i = 0; i < 6; i++) {
        html += '<div class="skel-card"><div class="skel-box" style="height:100px;border-radius:0"></div><div style="padding:10px 12px 0"><div class="skel-box" style="height:13px;width:70%"></div><div class="skel-box" style="height:10px;width:42%;margin-top:8px"></div></div></div>';
      }
      html += "</div>";
    }
    stateEl.innerHTML = html;
    stateEl.hidden = false;
  }
  function renderState(iconPaths, titleKey, bodyKey, actions) {
    stateEl.classList.remove("is-skeleton");
    stateEl.innerHTML = '<div class="state-icon"><svg viewBox="0 0 24 24" width="52" height="52" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + iconPaths + "</svg></div>" +
      (titleKey ? "<h2>" + esc(t(titleKey)) + "</h2>" : "") +
      (bodyKey ? "<p>" + esc(t(bodyKey)) + "</p>" : "");
    var list = Array.isArray(actions) ? actions : (actions ? [actions] : []);
    if (list.length) {
      var wrap = document.createElement("div");
      wrap.className = "state-actions";
      list.forEach(function (action, idx) {
        var btn = document.createElement("button");
        btn.type = "button";
        btn.className = action.primary === false ? "btn" : (idx === 0 ? "btn primary" : "btn");
        btn.textContent = t(action.labelKey);
        btn.addEventListener("click", action.onClick);
        wrap.appendChild(btn);
      });
      stateEl.appendChild(wrap);
    }
    stateEl.hidden = false;
  }
  function render() {
    var items = visibleItems();
    var isList = state.view === "list";
    updateTitle();
    renderCrumbs(items.length);
    renderPending();
    if (searchClearBtn) searchClearBtn.hidden = !searchInput.value;
    document.querySelectorAll("[data-nav]").forEach(function (el) {
      el.setAttribute("aria-pressed", String(!state.query && el.getAttribute("data-nav") === state.nav));
    });
    document.querySelectorAll("[data-view]").forEach(function (el) {
      el.setAttribute("aria-pressed", String(el.getAttribute("data-view") === state.view));
    });
    var SORT_LABEL_KEY = { name: "colName", size: "colSize", uploaded: "colUpdated" };
    document.querySelectorAll("[data-sort]").forEach(function (el) {
      var key = el.getAttribute("data-sort");
      var active = state.sort.key === key;
      var label = t(SORT_LABEL_KEY[key] || key);
      el.setAttribute("aria-pressed", String(active));
      el.setAttribute(
        "aria-label",
        active
          ? t("sortBy", { label: label, dir: t(state.sort.dir === "asc" ? "sortAsc" : "sortDesc") })
          : t("sortAction", { label: label })
      );
    });
    document.querySelectorAll(".sort-arrow").forEach(function (el) {
      var key = el.getAttribute("data-arrow");
      el.textContent = state.sort.key === key ? (state.sort.dir === "asc" ? "\\u25B2" : "\\u25BC") : "";
    });

    var showSkeleton = state.loading && (!state.loadedOnce || !items.length);
    rowsEl.innerHTML = "";
    cardsEl.innerHTML = "";
    stateEl.hidden = true;
    currentVisible = items;
    pruneSelection(items);

    if (showSkeleton || state.failed || (!state.loading && !items.length)) {
      clearThumbs(null);
      syncSelectionUi();
      listHeadEl.hidden = true; rowsEl.hidden = true; cardsEl.hidden = true;
      if (showSkeleton) {
        renderSkeleton(isList);
      } else if (state.failed) {
        if (state.failStatus === 403) {
          renderState(${JSON.stringify(ICON_LOCK)}, "authDenied", "authDeniedBody", {
            labelKey: "retry",
            onClick: function () { load(); },
          });
        } else {
          renderState('<circle cx="12" cy="12" r="9"/><path d="M12 8v4"/><path d="M12 16h.01"/>', "errLoad", "errLoadBody", {
            labelKey: "retry",
            onClick: function () { load(); },
          });
        }
      } else if (state.query) {
        renderState('<circle cx="11" cy="11" r="7"/><path d="m21 21-4.3-4.3"/>', "emptySearchTitle", "emptySearchBody", {
          labelKey: "clearSearch",
          onClick: function () { clearSearch(true); },
        });
      } else if (state.nav === "recent") {
        renderState(${JSON.stringify(ICON_CLOCK)}, "emptyRecentTitle", "emptyRecentBody", {
          labelKey: "actionUpload",
          onClick: function () { fileInput.click(); },
        });
      } else if (state.path) {
        renderState(${JSON.stringify(ICON_FOLDER)}, "emptyFolderTitle", "emptyFolderBody", [
          { labelKey: "actionUpload", primary: true, onClick: function () { fileInput.click(); } },
          { labelKey: "actionNewFolder", primary: false, onClick: function (e) { openNewFolderDialog(e.currentTarget || e.target); } },
        ]);
      } else {
        renderState(${JSON.stringify(ICON_FOLDER)}, "emptyTitle", "emptyBody", [
          { labelKey: "actionUpload", primary: true, onClick: function () { fileInput.click(); } },
          { labelKey: "actionNewFolder", primary: false, onClick: function (e) { openNewFolderDialog(e.currentTarget || e.target); } },
        ]);
      }
      return;
    }

    listHeadEl.hidden = false;
    if (isList) listHeadEl.classList.remove("as-grid");
    else listHeadEl.classList.add("as-grid");
    rowsEl.hidden = !isList;
    cardsEl.hidden = isList;

    var thumbTargets = [];
    if (isList) {
      clearThumbs(null);
    } else {
      var activeThumbKeys = Object.create(null);
      items.forEach(function (item) {
        if (isThumbEligible(item)) activeThumbKeys[thumbKeyFor(item)] = true;
      });
      clearThumbs(activeThumbKeys);
    }

    items.forEach(function (item, index) {
      var kind = item.type === "folder" ? "folder" : kindOf(item.name);
      var sizeText = item.type === "folder"
        ? (item.count ? t(item.count === 1 ? "folderCountOne" : "folderCount", { count: item.count }) : t("folder"))
        : (fmtBytes(item.size) || "");
      var timeText = relTime(item.uploaded);
      var subHtml = "";
      if (item.sub) {
        subHtml = '<span class="name-sub">' + esc(item.sub) + "</span>";
      } else if (sizeText) {
        subHtml = '<span class="name-sub row-mobile-size">' + esc(sizeText) + "</span>";
      }
      var isSelected = Boolean(selectedPaths[item.path]);
      var canDrag = !folderBusy && !cleanupBusy && (item.type === "folder" || Boolean(item.etag));
      var selectLabel = t("selectItem", { name: item.name });
      var checkBtn = '<button type="button" role="checkbox" class="select-check' + (isList ? "" : " card-check") + '" data-select="' + index + '" aria-checked="' + isSelected + '" aria-label="' + esc(selectLabel) + '"><span class="check-box" aria-hidden="true"><span class="check-mark">' + CHECK_SVG + "</span></span></button>";
      var kebabLabel = t("itemMenuFor", { name: item.name });
      var kebab = '<button type="button" class="kebab" data-item="' + index + '" aria-haspopup="menu" aria-expanded="false" aria-label="' + esc(kebabLabel) + '" title="' + esc(kebabLabel) + '">' +
        '<svg viewBox="0 0 24 24" width="18" height="18" fill="currentColor" stroke="currentColor" stroke-width="1.5" aria-hidden="true"><circle cx="12" cy="5" r="1"/><circle cx="12" cy="12" r="1"/><circle cx="12" cy="19" r="1"/></svg></button>';
      if (isList) {
        var li = document.createElement("li");
        li.className = isSelected ? "row selected" : "row";
        li.setAttribute("data-item-idx", String(index));
        if (canDrag) { li.draggable = true; li.setAttribute("draggable", "true"); }
        if (item.type === "folder") li.setAttribute("data-folder-path", item.path);
        li.innerHTML =
          '<button type="button" class="row-link" data-open="' + index + '" aria-label="' + esc(item.name) + '"></button>' +
          '<span class="row-name">' + checkBtn + typeIcon(kind, 14) + '<span style="min-width:0">' +
          '<span class="name-text" style="display:block">' + esc(item.name) + "</span>" + subHtml + "</span></span>" +
          '<span class="row-size">' + esc(sizeText) + "</span>" +
          '<span class="row-time">' + esc(timeText) + "</span>" +
          kebab;
        rowsEl.appendChild(li);
      } else {
        var card = document.createElement("div");
        card.className = isSelected ? "card selected" : "card";
        card.setAttribute("data-item-idx", String(index));
        if (canDrag) { card.draggable = true; card.setAttribute("draggable", "true"); }
        if (item.type === "folder") card.setAttribute("data-folder-path", item.path);
        card.style.setProperty("--card-accent", KIND_ACCENT[kind] || KIND_ACCENT.file);
        var cardSub = item.sub ? '<div class="card-sub" title="' + esc(item.sub) + '">' + esc(item.sub) + "</div>" : "";
        var cardMetaText = item.type === "folder"
          ? sizeText
          : [sizeText, timeText].filter(Boolean).join(" · ");
        card.innerHTML =
          '<button type="button" class="row-link" data-open="' + index + '" aria-label="' + esc(item.name) + '"></button>' +
          checkBtn +
          '<div class="card-thumb"><svg viewBox="0 0 24 24" width="42" height="42" fill="none" stroke="currentColor" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">' + (KIND_ICON[kind] || KIND_ICON.file) + "</svg></div>" +
          '<div class="card-foot">' + typeIcon(kind, 13) +
          '<div class="card-meta"><div class="card-name">' + esc(item.name) + "</div>" + cardSub + '<div class="card-time">' + esc(cardMetaText) + "</div></div>" +
          kebab + "</div>";
        cardsEl.appendChild(card);
        if (isThumbEligible(item) && typeof card.querySelector === "function") {
          var thumbEl = card.querySelector(".card-thumb");
          if (thumbEl) thumbTargets.push({ el: thumbEl, path: item.path, cacheKey: thumbKeyFor(item) });
        }
      }
    });
    syncSelectionUi();
    if (!isList && thumbTargets.length) observeGridThumbs(thumbTargets);
  }

  // ---- Open (navigate / preview) ----
  function openItem(item, trigger) {
    if (item.type === "folder") {
      clearSelection(false);
      state.nav = "files";
      state.query = "";
      searchInput.value = "";
      state.path = item.path;
      syncUrl("push");
      render();
      if (mainEl && typeof mainEl.focus === "function") mainEl.focus();
      return;
    }
    openPreview(item, trigger);
  }
  document.addEventListener("click", function (e) {
    var check = e.target.closest ? e.target.closest(".select-check[data-select]") : null;
    if (check) {
      e.preventDefault();
      e.stopPropagation();
      closeMenus(false);
      var idx = Number(check.getAttribute("data-select"));
      var item = currentVisible[idx];
      if (!item) return;
      var nextState = !selectedPaths[item.path];
      if (e.shiftKey && lastSelectedIndex >= 0 && lastSelectedIndex < currentVisible.length) {
        var lo = Math.min(lastSelectedIndex, idx);
        var hi = Math.max(lastSelectedIndex, idx);
        for (var i = lo; i <= hi; i++) {
          if (nextState) selectedPaths[currentVisible[i].path] = true;
          else delete selectedPaths[currentVisible[i].path];
        }
      } else {
        if (nextState) selectedPaths[item.path] = true;
        else delete selectedPaths[item.path];
      }
      lastSelectedIndex = idx;
      syncSelectionUi();
      return;
    }
    var opener = e.target.closest ? e.target.closest("[data-open]") : null;
    if (!opener) return;
    var item = currentVisible[Number(opener.getAttribute("data-open"))];
    if (item) openItem(item, opener);
  });
  if (selectAllBtn) {
    selectAllBtn.addEventListener("click", function () {
      if (selectAllBtn.disabled || !currentVisible.length) return;
      if (selectedCount() === currentVisible.length) {
        clearSelection(true);
      } else {
        currentVisible.forEach(function (item) { selectedPaths[item.path] = true; });
        lastSelectedIndex = currentVisible.length - 1;
        syncSelectionUi();
      }
    });
  }
  if (bulkClearBtn) {
    bulkClearBtn.addEventListener("click", function () { clearSelection(true); });
  }
  if (bulkMoveBtn) {
    bulkMoveBtn.addEventListener("click", function () {
      var plan = buildBulkPlan(selectedVisibleItems());
      if (!plan) return;
      openBulkMoveDialog(plan, null, bulkMoveBtn);
    });
  }
  if (bulkDeleteBtn) {
    bulkDeleteBtn.addEventListener("click", function () {
      var plan = buildBulkPlan(selectedVisibleItems());
      if (!plan) return;
      actionTarget = null;
      actionEntries = null;
      bulkActionPlan = plan;
      deleteOpener = bulkDeleteBtn;
      var totalEntries = 0;
      plan.forEach(function (step) { totalEntries += step.entries ? step.entries.length : 1; });
      deleteBody.textContent = t("bulkDeleteBody", { count: plan.length, entries: totalEntries });
      deleteDialog.showModal();
    });
  }

  // ---- Preview ----
  var previewEl = document.getElementById("preview");
  var previewBody = document.getElementById("preview-body");
  var previewName = document.getElementById("preview-name");
  var previewMeta = document.getElementById("preview-meta");
  var previewNav = document.getElementById("preview-nav");
  var previewPos = document.getElementById("preview-pos");
  var previewPrevBtn = document.getElementById("preview-prev");
  var previewNextBtn = document.getElementById("preview-next");
  var previewCloseBtn = document.getElementById("preview-close");
  var previewFocusEnd = document.getElementById("preview-focus-end");
  var previewTarget = null;
  var previewUrl = null;
  var previewOpener = null;
  var previewRequest = 0;
  var PREVIEW_TEXT_MAX = 1024 * 1024;
  var PREVIEW_MEDIA_MAX = 25 * 1024 * 1024;
  function previewFocusable() {
    if (!previewEl || typeof previewEl.querySelectorAll !== "function") return [];
    return Array.prototype.filter.call(
      previewEl.querySelectorAll("button:not([disabled]):not([hidden]), a[href], audio[controls], video[controls], [tabindex]:not([tabindex='-1'])"),
      function (el) {
        return el !== previewFocusEnd && !el.hidden && !el.disabled && (!el.closest || !el.closest("[hidden]"));
      }
    );
  }
  if (previewFocusEnd) {
    previewFocusEnd.addEventListener("focus", function () {
      if (!previewEl.classList.contains("open")) return;
      var list = previewFocusable();
      if (list.length && typeof list[0].focus === "function") list[0].focus();
      else if (typeof previewEl.focus === "function") previewEl.focus();
    });
  }
  function previewFiles() {
    return currentVisible.filter(function (entry) { return entry.type === "file"; });
  }
  function updatePreviewChrome(item) {
    if (previewMeta) {
      previewMeta.textContent = [fmtBytes(item.size), relTime(item.uploaded)].filter(Boolean).join(" · ");
    }
    var files = previewFiles();
    var idx = -1;
    for (var i = 0; i < files.length; i++) {
      if (files[i].path === item.path) { idx = i; break; }
    }
    var multi = files.length > 1 && idx >= 0;
    if (previewNav) previewNav.hidden = !multi;
    if (previewPos) previewPos.textContent = multi ? (idx + 1) + " / " + files.length : "";
    if (previewPrevBtn) previewPrevBtn.disabled = !multi || idx <= 0;
    if (previewNextBtn) previewNextBtn.disabled = !multi || idx >= files.length - 1;
  }
  function stepPreview(delta, keepButtonFocus) {
    if (!previewTarget || !previewEl.classList.contains("open")) return;
    var files = previewFiles();
    var idx = -1;
    for (var i = 0; i < files.length; i++) {
      if (files[i].path === previewTarget.path) { idx = i; break; }
    }
    var nextIdx = idx + delta;
    if (idx < 0 || nextIdx < 0 || nextIdx >= files.length) return;
    var keepFocusEl = keepButtonFocus ? document.activeElement : null;
    openPreview(files[nextIdx], previewOpener, true);
    if (keepFocusEl && !keepFocusEl.disabled && typeof keepFocusEl.focus === "function") {
      keepFocusEl.focus();
    } else if (previewCloseBtn && typeof previewCloseBtn.focus === "function") {
      previewCloseBtn.focus();
    }
  }
  function closePreview(restoreFocus) {
    var wasOpen = previewEl.classList.contains("open");
    previewRequest++;
    previewEl.classList.remove("open");
    if (previewFocusEnd) previewFocusEnd.hidden = true;
    if (typeof previewBody.querySelectorAll === "function") {
      previewBody.querySelectorAll("audio, video").forEach(function (media) {
        if (typeof media.pause === "function") media.pause();
        if (typeof media.removeAttribute === "function") media.removeAttribute("src");
        if (typeof media.load === "function") media.load();
      });
    }
    previewBody.innerHTML = "";
    if (previewUrl) { URL.revokeObjectURL(previewUrl); previewUrl = null; }
    previewTarget = null;
    if (wasOpen) {
      appEl.inert = false;
      fabEl.inert = false;
      if (tray) tray.inert = false;
      var opener = previewOpener;
      previewOpener = null;
      if (restoreFocus !== false) {
        if (opener && typeof opener.focus === "function" && (typeof opener.isConnected !== "boolean" || opener.isConnected)) {
          opener.focus();
        } else if (mainEl && typeof mainEl.focus === "function") {
          mainEl.focus();
        }
      }
    }
  }
  function openPreview(item, trigger, preserveFocus) {
    var opener = trigger || (previewEl.classList.contains("open") ? previewOpener : document.activeElement);
    closePreview(false);
    previewOpener = opener;
    var request = previewRequest;
    function isCurrent() { return request === previewRequest; }
    function showReadFailure() {
      if (!isCurrent()) return;
      fallbackPreview("previewReadFailed", function () {
        if (isCurrent()) openPreview(item);
      });
    }
    previewTarget = item;
    previewName.textContent = item.name;
    updatePreviewChrome(item);
    previewBody.innerHTML = '<div class="preview-fallback" role="status"><span class="spin" aria-hidden="true"></span><span>' + esc(t("loading")) + "</span></div>";
    previewEl.classList.add("open");
    appEl.inert = true;
    fabEl.inert = true;
    if (tray) tray.inert = true;
    if (!preserveFocus) {
      if (previewCloseBtn && typeof previewCloseBtn.focus === "function") previewCloseBtn.focus();
      else if (typeof previewEl.focus === "function") previewEl.focus();
    }
    var kind = kindOf(item.name);
    var ext = extOf(item.name);
    if (PREVIEW_IMAGE_EXT[ext]) {
      api(fileUrl(item.path), null, isCurrent).then(function (r) {
        if (!isCurrent()) return;
        if (!r.ok) throw new Error("http " + r.status);
        return r.blob();
      }).then(function (blob) {
        if (!isCurrent()) return;
        previewUrl = URL.createObjectURL(blob);
        previewBody.innerHTML = "";
        var img = document.createElement("img");
        img.src = previewUrl;
        img.alt = item.name;
        img.addEventListener("error", function () { showReadFailure(); });
        previewBody.appendChild(img);
      }).catch(showReadFailure);
      return;
    }
    var mediaMime = PREVIEW_AUDIO_EXT[ext] || PREVIEW_VIDEO_EXT[ext] || "";
    if (mediaMime) {
      if ((item.size || 0) > PREVIEW_MEDIA_MAX) {
        fallbackPreview("previewTooBig");
        return;
      }
      var isAudio = Boolean(PREVIEW_AUDIO_EXT[ext]);
      api(fileUrl(item.path), null, isCurrent).then(function (r) {
        if (!isCurrent()) return;
        if (!r.ok) throw new Error("http " + r.status);
        return r.blob();
      }).then(function (blob) {
        if (!isCurrent()) return;
        if (blob && blob.size > PREVIEW_MEDIA_MAX) {
          fallbackPreview("previewTooBig");
          return;
        }
        var typedBlob = typeof Blob === "function" ? new Blob([blob], { type: mediaMime }) : blob;
        previewUrl = URL.createObjectURL(typedBlob);
        previewBody.innerHTML = "";
        var media = document.createElement(isAudio ? "audio" : "video");
        media.controls = true;
        media.setAttribute("controls", "");
        media.preload = "metadata";
        if (!isAudio) {
          media.playsInline = true;
          media.setAttribute("playsinline", "");
        }
        media.setAttribute("aria-label", t("previewMediaLabel", { name: item.name }));
        media.src = previewUrl;
        media.addEventListener("error", function () {
          if (!isCurrent()) return;
          if (previewUrl) { URL.revokeObjectURL(previewUrl); previewUrl = null; }
          if (media.error && media.error.code === 4) fallbackPreview("previewNone");
          else showReadFailure();
        });
        if (isAudio) {
          var card = document.createElement("div");
          card.className = "preview-audio-card";
          var badge = document.createElement("div");
          badge.className = "preview-audio-icon";
          badge.innerHTML = typeIcon("audio", 24);
          var labelEl = document.createElement("div");
          labelEl.className = "preview-audio-name";
          labelEl.textContent = item.name;
          card.append(badge, labelEl, media);
          previewBody.appendChild(card);
        } else {
          previewBody.appendChild(media);
        }
        if (previewFocusEnd) previewFocusEnd.hidden = false;
      }).catch(showReadFailure);
      return;
    }
    if (kind === "text" && (item.size || 0) <= PREVIEW_TEXT_MAX) {
      api(fileUrl(item.path), null, isCurrent).then(function (r) {
        if (!isCurrent()) return;
        if (!r.ok) throw new Error("http " + r.status);
        return r.text();
      }).then(function (text) {
        if (!isCurrent()) return;
        previewBody.innerHTML = "";
        var pre = document.createElement("pre");
        pre.tabIndex = 0;
        pre.setAttribute("role", "region");
        pre.setAttribute("aria-label", t("previewTextLabel", { name: item.name }));
        pre.textContent = text;
        previewBody.appendChild(pre);
      }).catch(showReadFailure);
      return;
    }
    fallbackPreview(kind === "text" ? "previewTooBig" : "previewNone");
  }
  function fallbackPreview(msgKey, retry) {
    if (previewFocusEnd) previewFocusEnd.hidden = true;
    previewBody.innerHTML = "";
    var box = document.createElement("div");
    box.className = "preview-fallback";
    var msg = document.createElement("span");
    msg.textContent = t(msgKey);
    box.appendChild(msg);
    if (retry) {
      msg.setAttribute("role", "alert");
      var retryButton = document.createElement("button");
      retryButton.type = "button";
      retryButton.className = "btn primary";
      retryButton.textContent = t("previewRetry");
      retryButton.addEventListener("click", retry);
      box.appendChild(retryButton);
    }
    var btn = document.createElement("button");
    btn.type = "button"; btn.className = retry ? "btn" : "btn primary"; btn.textContent = t("download");
    btn.addEventListener("click", function () { if (previewTarget) download(previewTarget); });
    box.appendChild(btn);
    previewBody.appendChild(box);
  }
  document.getElementById("preview-close").addEventListener("click", closePreview);
  document.getElementById("preview-download").addEventListener("click", function () {
    if (previewTarget) download(previewTarget);
  });
  if (previewPrevBtn) previewPrevBtn.addEventListener("click", function () { stepPreview(-1, true); });
  if (previewNextBtn) previewNextBtn.addEventListener("click", function () { stepPreview(1, true); });
  previewEl.addEventListener("click", function (e) {
    if (e.target === previewEl || e.target === previewBody) closePreview();
  });

  // ---- Download ----
  function download(item) {
    api(fileUrl(item.path)).then(function (r) {
      if (!r.ok) throw new Error("http " + r.status);
      return r.blob();
    }).then(function (blob) {
      var url = URL.createObjectURL(blob);
      var a = document.createElement("a");
      a.href = url;
      a.download = item.name;
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(function () { URL.revokeObjectURL(url); }, 4000);
    }).catch(function () { toast(t("errAction")); });
  }

  // ---- Floating menus ----
  var newMenu = document.getElementById("new-menu");
  var itemMenu = document.getElementById("item-menu");
  var newBtn = document.getElementById("new-btn");
  var menuTarget = null;
  var menuAnchor = null;

  function closeMenus(restoreFocus) {
    var prevAnchor = menuAnchor;
    var wasOpen = newMenu.classList.contains("open") || itemMenu.classList.contains("open");
    newMenu.classList.remove("open");
    itemMenu.classList.remove("open");
    newBtn.setAttribute("aria-expanded", "false");
    fabEl.setAttribute("aria-expanded", "false");
    if (prevAnchor && typeof prevAnchor.setAttribute === "function") prevAnchor.setAttribute("aria-expanded", "false");
    menuAnchor = null;
    if (restoreFocus && wasOpen && prevAnchor && typeof prevAnchor.focus === "function" && (typeof prevAnchor.isConnected !== "boolean" || prevAnchor.isConnected)) {
      prevAnchor.focus();
    }
  }
  function openMenuAt(menu, anchor) {
    closeMenus(false);
    menuAnchor = anchor;
    if (anchor && typeof anchor.setAttribute === "function") anchor.setAttribute("aria-expanded", "true");
    menu.classList.add("open");
    var r = anchor.getBoundingClientRect();
    var mw = menu.offsetWidth, mh = menu.offsetHeight;
    var x = Math.min(r.left, window.innerWidth - mw - 8);
    var y = r.bottom + 6;
    if (y + mh > window.innerHeight - 8) y = Math.max(8, r.top - mh - 6);
    menu.style.left = Math.max(8, x) + "px";
    menu.style.top = y + "px";
    var first = menu.querySelector(".menu-item:not([hidden]):not([disabled])") || menu.querySelector(".menu-item:not([hidden])");
    if (first && typeof first.focus === "function") first.focus();
  }
  [newMenu, itemMenu].forEach(function (menu) {
    menu.addEventListener("keydown", function (e) {
      if (!menu.classList.contains("open")) return;
      if (e.key === "Tab") { closeMenus(false); return; }
      if (typeof menu.querySelectorAll !== "function") return;
      if (e.key !== "ArrowDown" && e.key !== "ArrowUp" && e.key !== "Home" && e.key !== "End") return;
      var items = Array.prototype.filter.call(menu.querySelectorAll('[role="menuitem"]'), function (el) {
        return !el.hidden && !el.disabled;
      });
      if (!items.length) return;
      e.preventDefault();
      var idx = items.indexOf(document.activeElement);
      if (e.key === "Home") idx = 0;
      else if (e.key === "End") idx = items.length - 1;
      else if (e.key === "ArrowDown") idx = idx < 0 ? 0 : (idx + 1) % items.length;
      else idx = idx <= 0 ? items.length - 1 : idx - 1;
      items[idx].focus();
    });
  });
  newBtn.addEventListener("click", function (e) {
    e.stopPropagation();
    if (newMenu.classList.contains("open")) { closeMenus(true); return; }
    openMenuAt(newMenu, newBtn);
  });
  fabEl.addEventListener("click", function (e) {
    e.stopPropagation();
    if (newMenu.classList.contains("open")) { closeMenus(true); return; }
    openMenuAt(newMenu, fabEl);
  });
  document.addEventListener("click", function (e) {
    if (!newMenu.contains(e.target) && !itemMenu.contains(e.target)) closeMenus(false);
  });
  document.addEventListener("keydown", function (e) {
    if (e.key === "Escape" && !e.isComposing && e.keyCode !== 229) {
      if (newMenu.classList.contains("open") || itemMenu.classList.contains("open")) {
        e.preventDefault();
        closeMenus(true);
      } else if (previewEl.classList.contains("open")) {
        e.preventDefault();
        closePreview(true);
      } else if (!hasOpenOverlay() && !isTextInput(document.activeElement) && selectedCount() > 0) {
        e.preventDefault();
        clearSelection(true);
      }
      return;
    }
    if ((e.key === "ArrowLeft" || e.key === "ArrowRight") && previewEl.classList.contains("open") && !e.ctrlKey && !e.metaKey && !e.altKey && !e.isComposing && e.keyCode !== 229) {
      var activeTag = document.activeElement && document.activeElement.tagName;
      if (activeTag !== "PRE" && activeTag !== "AUDIO" && activeTag !== "VIDEO") {
        e.preventDefault();
        stepPreview(e.key === "ArrowLeft" ? -1 : 1, false);
        return;
      }
    }
    if (e.key === "Tab") {
      if (newMenu.classList.contains("open") || itemMenu.classList.contains("open")) {
        closeMenus(false);
        return;
      }
      if (previewEl.classList.contains("open") && typeof previewEl.querySelectorAll === "function") {
        var focusable = previewFocusable();
        if (!focusable.length) { e.preventDefault(); previewEl.focus(); return; }
        var first = focusable[0], last = focusable[focusable.length - 1];
        var active = document.activeElement;
        var inside = typeof previewEl.contains === "function" && previewEl.contains(active);
        if (e.shiftKey) {
          if (!inside || active === first || active === previewEl) { e.preventDefault(); last.focus(); }
        } else {
          var inNativeMedia = Boolean(active && (active.tagName === "AUDIO" || active.tagName === "VIDEO"));
          if (inNativeMedia) return;
          if (!inside || active === last) { e.preventDefault(); first.focus(); }
        }
      }
    }
  });
  window.addEventListener("resize", function () { closeMenus(false); });
  document.getElementById("main").addEventListener("scroll", function () { closeMenus(false); });

  document.addEventListener("click", function (e) {
    var kebab = e.target.closest ? e.target.closest(".kebab") : null;
    if (!kebab) return;
    e.preventDefault();
    e.stopPropagation();
    if (itemMenu.classList.contains("open") && menuAnchor === kebab) {
      closeMenus(true);
      return;
    }
    var item = currentVisible[Number(kebab.getAttribute("data-item"))];
    if (!item || folderBusy || cleanupBusy) return;
    menuTarget = item;
    itemMenu.querySelector('[data-action="download"]').hidden = item.type === "folder";
    ["rename", "move", "delete"].forEach(function (action) {
      var button = itemMenu.querySelector('[data-action="' + action + '"]');
      if (!button) return;
      button.disabled = item.type === "folder" ? !folderSnapshot(item) : !item.etag;
      button.title = button.disabled ? t(item.type === "folder" ? "folderUnavailable" : "errRevision", { count: ${MAX_FOLDER_OBJECTS}, size: fmtBytes(${MAX_FOLDER_TOTAL_BYTES}) }) : "";
    });
    if (item.type === "file" && !item.etag) toast(t("errRevision"));
    openMenuAt(itemMenu, kebab);
  }, true);

  // ---- Navigation ----
  if (brandLink) {
    brandLink.addEventListener("click", function (e) {
      if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey || e.button) return;
      e.preventDefault();
      clearSelection(false);
      state.nav = "files";
      state.path = "";
      state.query = "";
      searchInput.value = "";
      syncUrl("push");
      render();
      if (mainEl && typeof mainEl.focus === "function") mainEl.focus();
    });
  }
  document.querySelectorAll("[data-nav]").forEach(function (el) {
    el.addEventListener("click", function () {
      clearSelection(false);
      state.nav = el.getAttribute("data-nav");
      state.path = "";
      state.query = "";
      searchInput.value = "";
      if (state.nav === "recent") state.sort = { key: "uploaded", dir: "desc" };
      syncUrl("push");
      render();
    });
  });
  document.querySelectorAll("[data-view]").forEach(function (el) {
    el.addEventListener("click", function () {
      state.view = el.getAttribute("data-view");
      try { localStorage.setItem("takos-storage-view", state.view); } catch (e) { /* ignore */ }
      render();
    });
  });
  document.querySelectorAll("[data-sort]").forEach(function (el) {
    el.addEventListener("click", function () {
      var key = el.getAttribute("data-sort");
      if (state.sort.key === key) {
        state.sort.dir = state.sort.dir === "asc" ? "desc" : "asc";
      } else {
        state.sort = { key: key, dir: key === "name" ? "asc" : "desc" };
      }
      lastSelectedIndex = -1;
      render();
    });
  });

  // ---- Search ----
  var searchTimer;
  function clearSearch(refocus) {
    clearTimeout(searchTimer);
    var hadQuery = Boolean(state.query);
    searchInput.value = "";
    state.query = "";
    if (searchClearBtn) searchClearBtn.hidden = true;
    clearSelection(false);
    if (hadQuery) syncUrl("push");
    render();
    if (refocus && typeof searchInput.focus === "function") searchInput.focus();
  }
  searchInput.addEventListener("input", function () {
    if (searchClearBtn) searchClearBtn.hidden = !searchInput.value;
    clearTimeout(searchTimer);
    searchTimer = setTimeout(function () {
      var prevQuery = state.query;
      var nextQuery = searchInput.value.trim();
      if (nextQuery !== prevQuery) {
        clearSelection(false);
        state.query = nextQuery;
        syncUrl(Boolean(prevQuery) === Boolean(nextQuery) ? "replace" : "push");
      }
      render();
    }, 150);
  });
  searchInput.addEventListener("keydown", function (e) {
    if (e.key === "Escape" && !e.isComposing && e.keyCode !== 229 && (searchInput.value || state.query)) {
      e.preventDefault();
      clearSearch(true);
    }
  });
  if (searchClearBtn) {
    searchClearBtn.addEventListener("click", function () { clearSearch(true); });
  }
  function isTextInput(el) {
    if (!el) return false;
    if (el.isContentEditable) return true;
    var tag = el.tagName || "";
    return tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT";
  }
  function hasOpenOverlay() {
    if (previewEl.classList.contains("open") || newMenu.classList.contains("open") || itemMenu.classList.contains("open")) return true;
    if (typeof document.querySelector === "function" && document.querySelector("dialog[open]")) return true;
    return Boolean(
      (nameDialog && nameDialog.open) ||
      (moveDialog && moveDialog.open) ||
      (deleteDialog && deleteDialog.open) ||
      (cleanupDialog && cleanupDialog.open) ||
      (folderResultDialog && folderResultDialog.open) ||
      (shortcutsDialog && shortcutsDialog.open)
    );
  }
  function openShortcutsDialog(trigger) {
    if (!shortcutsDialog) return;
    shortcutsOpener = trigger || document.activeElement;
    shortcutsDialog.showModal();
  }
  if (shortcutsBtn) {
    shortcutsBtn.addEventListener("click", function () {
      openShortcutsDialog(shortcutsBtn);
    });
  }
  if (shortcutsDialog) {
    shortcutsDialog.addEventListener("close", function () {
      if (shortcutsDialog.open) return;
      var opener = shortcutsOpener;
      shortcutsOpener = null;
      restoreDialogFocus(opener);
    });
  }
  function isFocusInFileList(active) {
    if (!active) return false;
    var container = state.view === "list" ? rowsEl : cardsEl;
    if (!container || container.hidden) return false;
    if (active === mainEl || active === selectAllBtn || active === container) return true;
    if (typeof container.contains === "function" && container.contains(active)) return true;
    if (active.classList && (active.classList.contains("row-link") || active.classList.contains("select-check") || active.classList.contains("kebab"))) {
      return !active.closest || Boolean(active.closest("#rows, #cards"));
    }
    return false;
  }
  document.addEventListener("keydown", function (e) {
    if (e.isComposing || e.keyCode === 229) return;
    if (appEl && appEl.hidden) return;
    if ((e.ctrlKey || e.metaKey) && !e.altKey && !e.shiftKey && (e.key === "a" || e.key === "A")) {
      if (!hasOpenOverlay() && !isTextInput(document.activeElement) && !state.loading && !state.failed && !folderBusy && !cleanupBusy && currentVisible.length > 0 && isFocusInFileList(document.activeElement)) {
        e.preventDefault();
        currentVisible.forEach(function (item) { selectedPaths[item.path] = true; });
        lastSelectedIndex = currentVisible.length - 1;
        syncSelectionUi();
      }
      return;
    }
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    if (e.key === "?" && !isTextInput(document.activeElement)) {
      if (shortcutsDialog && shortcutsDialog.open) {
        e.preventDefault();
        shortcutsDialog.close();
        return;
      }
      if (!hasOpenOverlay()) {
        e.preventDefault();
        openShortcutsDialog(document.activeElement);
        return;
      }
    }
    if (hasOpenOverlay() || isTextInput(document.activeElement)) return;
    if (e.key === "/" && document.activeElement !== searchInput) {
      e.preventDefault();
      searchInput.focus();
      return;
    }
    if (!e.shiftKey && !folderBusy && !cleanupBusy) {
      if (e.key === "n") {
        e.preventDefault();
        openNewFolderDialog(document.activeElement);
        return;
      }
      if (e.key === "u") {
        e.preventDefault();
        fileInput.click();
        return;
      }
    }
    if (e.key === "Backspace" && !e.shiftKey && state.nav === "files" && !state.query && state.path) {
      e.preventDefault();
      var trimmed = state.path.slice(0, -1);
      var slash = trimmed.lastIndexOf("/");
      clearSelection(false);
      state.path = slash >= 0 ? trimmed.slice(0, slash + 1) : "";
      syncUrl("push");
      render();
      if (mainEl && typeof mainEl.focus === "function") mainEl.focus();
      return;
    }
    var isGridArrow = state.view === "grid" && (e.key === "ArrowLeft" || e.key === "ArrowRight");
    if (e.key === "ArrowDown" || e.key === "ArrowUp" || e.key === "Home" || e.key === "End" || isGridArrow) {
      var container = state.view === "list" ? rowsEl : cardsEl;
      if (!container || container.hidden || typeof container.querySelectorAll !== "function") return;
      var links = Array.prototype.slice.call(container.querySelectorAll(".row-link"));
      if (!links.length) return;
      var active = document.activeElement;
      var idx = links.indexOf(active);
      var onItem = idx >= 0;
      if (!onItem && active && active.classList && (active.classList.contains("kebab") || active.classList.contains("select-check"))) {
        var attr = active.classList.contains("kebab") ? "data-item" : "data-select";
        var rawIdx = active.getAttribute(attr);
        var itemIdx = rawIdx !== null && rawIdx !== "" ? Number(rawIdx) : NaN;
        if (!isNaN(itemIdx) && itemIdx >= 0 && itemIdx < links.length) {
          idx = itemIdx;
          onItem = true;
        }
      }
      var canEnter = !active || active === mainEl || active === document.body || (active === selectAllBtn && e.key === "ArrowDown");
      if ((e.key === "Home" || e.key === "End") && !onItem) return;
      if (!onItem && !canEnter) return;
      e.preventDefault();
      var forward = e.key === "ArrowDown" || e.key === "ArrowRight";
      var nextIdx;
      if (e.key === "Home") nextIdx = 0;
      else if (e.key === "End") nextIdx = links.length - 1;
      else if (onItem) nextIdx = forward ? Math.min(idx + 1, links.length - 1) : Math.max(idx - 1, 0);
      else nextIdx = forward ? 0 : links.length - 1;
      var targetLink = links[nextIdx];
      if (targetLink && typeof targetLink.focus === "function") {
        targetLink.focus();
        if (typeof targetLink.scrollIntoView === "function") targetLink.scrollIntoView({ block: "nearest" });
      }
    }
  });

  // ---- Upload ----
  var fileInput = document.getElementById("file-input");
  var trayList = document.getElementById("tray-list");
  var trayProgress = document.getElementById("tray-progress");
  var uploadEntries = [];
  function renderTrayHeader() {
    if (!trayProgress) return;
    var total = uploadEntries.length;
    if (!total) { trayProgress.textContent = ""; return; }
    var done = 0, failed = 0;
    uploadEntries.forEach(function (entry) {
      if (entry.status === "done") done += 1;
      else if (entry.status === "failed") failed += 1;
    });
    trayProgress.textContent = failed > 0
      ? t("upProgressFailed", { done: done, total: total, failed: failed })
      : t("upProgress", { done: done, total: total });
  }
  function paintUploadEntry(entry) {
    if (entry.dismissed) return;
    if (entry.status === "uploading") {
      entry.statusEl.textContent = t("upUploading");
      entry.statusEl.className = "tray-status";
      entry.li.replaceChildren(entry.spinEl, entry.nameEl, entry.statusEl);
    } else if (entry.status === "done") {
      entry.statusEl.textContent = t("upDone");
      entry.statusEl.className = "tray-status ok";
      entry.li.replaceChildren(entry.nameEl, entry.statusEl);
    } else {
      entry.statusEl.textContent = entry.errorStatus === 412
        ? t("upConflict")
        : entry.errorStatus === 413
          ? t("upTooLarge")
          : t("upFailed");
      entry.statusEl.className = "tray-status fail";
      entry.retryBtn.textContent = t("upRetry");
      entry.retryBtn.setAttribute("aria-label", t("upRetryFor", { name: entry.name }));
      entry.li.replaceChildren(entry.nameEl, entry.statusEl, entry.retryBtn);
    }
  }
  function repaintUploadEntries() {
    uploadEntries.forEach(paintUploadEntry);
  }
  function startUploadEntry(entry, onSettled) {
    var file = entry.file;
    if (!file || entry.dismissed) return;
    entry.status = "uploading";
    entry.errorStatus = null;
    paintUploadEntry(entry);
    renderTrayHeader();
    api(fileUrl(entry.path), {
      method: "PUT",
      headers: {
        "content-type": file.type || "application/octet-stream",
        "if-none-match": "*",
      },
      body: file,
    }).then(function (r) {
      checkMutationResponse(r);
      entry.file = null;
      if (!entry.dismissed) {
        entry.status = "done";
        paintUploadEntry(entry);
        renderTrayHeader();
      }
      if (onSettled) onSettled(true);
    }).catch(function (error) {
      if (entry.dismissed) {
        entry.file = null;
      } else {
        entry.status = "failed";
        entry.errorStatus = error && error.status ? error.status : null;
        paintUploadEntry(entry);
        renderTrayHeader();
        toast(
          entry.errorStatus === 412
            ? t("errConflict")
            : entry.errorStatus === 413
              ? t("errTooLarge", { name: entry.name })
              : t("errUpload", { name: entry.name })
        );
      }
      if (onSettled) onSettled(false, error && error.status);
    });
  }
  document.getElementById("tray-close").addEventListener("click", function () {
    tray.classList.remove("open");
    uploadEntries.forEach(function (entry) {
      entry.dismissed = true;
      entry.file = null;
    });
    uploadEntries = [];
    trayList.innerHTML = "";
    renderTrayHeader();
  });
  function uploadFiles(files) {
    if (!files || !files.length) return;
    tray.classList.add("open");
    var pending = files.length;
    var basePath = state.path;
    Array.prototype.forEach.call(files, function (file) {
      var li = document.createElement("li");
      var spinEl = document.createElement("span");
      spinEl.className = "spin";
      spinEl.setAttribute("aria-hidden", "true");
      var nameEl = document.createElement("span");
      nameEl.className = "tray-name";
      nameEl.textContent = file.name;
      var statusEl = document.createElement("span");
      statusEl.className = "tray-status";
      var retryBtn = document.createElement("button");
      retryBtn.type = "button";
      retryBtn.className = "tray-retry";
      var entry = {
        file: file,
        name: file.name,
        path: basePath + file.name,
        status: "uploading",
        dismissed: false,
        li: li,
        spinEl: spinEl,
        nameEl: nameEl,
        statusEl: statusEl,
        retryBtn: retryBtn,
      };
      retryBtn.addEventListener("click", function () {
        if (entry.dismissed || entry.status !== "failed" || !entry.file) return;
        startUploadEntry(entry, function (ok, status) { if (ok || status === 412) load(); });
      });
      uploadEntries.push(entry);
      trayList.appendChild(li);
      startUploadEntry(entry, function () {
        pending -= 1;
        if (pending === 0) load();
      });
    });
  }
  fileInput.addEventListener("change", function () {
    uploadFiles(fileInput.files);
    fileInput.value = "";
  });

  // Drag & drop: external OS file uploads vs internal item CAS moves.
  var dropOverlay = document.getElementById("drop-overlay");
  var dragDepth = 0;
  function clearDropHighlight() {
    if (activeDropTarget && activeDropTarget.classList) {
      activeDropTarget.classList.remove("drop-target");
    }
    activeDropTarget = null;
  }
  function setDropHighlight(el) {
    if (activeDropTarget === el) return;
    clearDropHighlight();
    activeDropTarget = el;
    if (activeDropTarget && activeDropTarget.classList) {
      activeDropTarget.classList.add("drop-target");
    }
  }
  function clearDragState() {
    dragItems = null;
    dragDepth = 0;
    if (dropOverlay && dropOverlay.classList) dropOverlay.classList.remove("active");
    clearDropHighlight();
    if (mainEl && typeof mainEl.querySelectorAll === "function") {
      mainEl.querySelectorAll(".is-dragging").forEach(function (el) {
        if (el.classList) el.classList.remove("is-dragging");
      });
    }
  }
  function isExternalFileDrag(e) {
    if (dragItems) return false;
    var types = e && e.dataTransfer && e.dataTransfer.types;
    if (!types) return false;
    return Array.prototype.indexOf.call(types, "Files") >= 0;
  }
  function canDropOnFolder(items, destFolder) {
    if (!items || !items.length || folderBusy || cleanupBusy || state.loading || state.failed) return false;
    if (typeof destFolder !== "string" || (destFolder !== "" && destFolder.slice(-1) !== "/")) return false;
    var movable = false;
    for (var i = 0; i < items.length; i++) {
      var item = items[i];
      if (item.type === "folder") {
        var destPath = destFolder + item.name + "/";
        if (destFolder === item.path || destFolder.indexOf(item.path) === 0 || destPath.indexOf(item.path) === 0 || item.path.indexOf(destPath) === 0) {
          return false;
        }
      }
      if (parentFolderOf(item) !== destFolder) movable = true;
    }
    return movable;
  }
  mainEl.addEventListener("dragstart", function (e) {
    if (folderBusy || cleanupBusy || state.loading || state.failed) { e.preventDefault(); return; }
    var host = e.target && e.target.closest ? e.target.closest("[data-item-idx]") : null;
    if (!host) return;
    var item = currentVisible[Number(host.getAttribute("data-item-idx"))];
    if (!item || (item.type === "file" && !item.etag)) { e.preventDefault(); return; }
    var selected = selectedPaths[item.path] ? selectedVisibleItems() : [];
    dragItems = selected.length > 1 ? selected : [item];
    if (host.classList) host.classList.add("is-dragging");
    if (e.dataTransfer) {
      try {
        e.dataTransfer.effectAllowed = "move";
        e.dataTransfer.setData("text/plain", item.path);
      } catch (err) { /* ignore synthetic drag events */ }
    }
  });
  function handleInternalDragEnter(e) {
    var target = e.target && e.target.closest ? e.target.closest("[data-folder-path]") : null;
    if (target && canDropOnFolder(dragItems, target.getAttribute("data-folder-path"))) {
      e.preventDefault();
      setDropHighlight(target);
    }
  }
  function handleInternalDragOver(e) {
    var target = e.target && e.target.closest ? e.target.closest("[data-folder-path]") : null;
    if (target && canDropOnFolder(dragItems, target.getAttribute("data-folder-path"))) {
      e.preventDefault();
      if (e.dataTransfer) e.dataTransfer.dropEffect = "move";
      setDropHighlight(target);
    } else {
      clearDropHighlight();
    }
  }
  function handleInternalDragLeave(e) {
    if (activeDropTarget && (!e.relatedTarget || (typeof activeDropTarget.contains === "function" && !activeDropTarget.contains(e.relatedTarget)))) {
      clearDropHighlight();
    }
  }
  function handleInternalDrop(e) {
    e.preventDefault();
    e.stopPropagation();
    var items = dragItems.slice();
    var target = e.target && e.target.closest ? e.target.closest("[data-folder-path]") : activeDropTarget;
    var destFolder = target ? target.getAttribute("data-folder-path") : null;
    clearDragState();
    if (destFolder == null || !canDropOnFolder(items, destFolder)) return;
    if (items.length === 1 && items[0].type === "file") {
      var file = items[0];
      if (!file.etag) { toast(t("errRevision")); load(); return; }
      api("/api/drive/move", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          source_path: file.path,
          destination_path: destFolder + file.name,
          source_etag: file.etag,
        }),
      }).then(checkMutationResponse).then(function () {
        clearSelection(false);
        toast(t("itemMoved"));
        load();
      }).catch(mutationFailed);
      return;
    }
    var dropFocusTarget = target && typeof target.querySelector === "function"
      ? (target.querySelector(".row-link") || (target.tagName === "BUTTON" ? target : mainEl))
      : (target && target.tagName === "BUTTON" ? target : mainEl);
    if (items.length === 1 && items[0].type === "folder") {
      var folder = items[0];
      var entries = folderSnapshot(folder);
      if (!entries) { folderUnavailable(); return; }
      bulkActionPlan = null;
      actionEntries = entries;
      actionTarget = folder;
      openMoveDialog(folder, dropFocusTarget, destFolder);
      return;
    }
    var plan = buildBulkPlan(items);
    if (!plan) return;
    openBulkMoveDialog(plan, destFolder, dropFocusTarget);
  }
  if (sideNavEl) {
    sideNavEl.addEventListener("dragenter", function (e) {
      if (dragItems) handleInternalDragEnter(e);
    });
    sideNavEl.addEventListener("dragover", function (e) {
      if (dragItems) handleInternalDragOver(e);
    });
    sideNavEl.addEventListener("dragleave", function (e) {
      if (dragItems) handleInternalDragLeave(e);
    });
    sideNavEl.addEventListener("drop", function (e) {
      if (dragItems) handleInternalDrop(e);
    });
  }
  mainEl.addEventListener("dragenter", function (e) {
    if (dragItems) {
      handleInternalDragEnter(e);
      return;
    }
    if (state.nav !== "files" || state.query || !isExternalFileDrag(e)) return;
    e.preventDefault();
    dragDepth += 1;
    dropOverlay.classList.add("active");
  });
  mainEl.addEventListener("dragover", function (e) {
    if (dragItems) {
      handleInternalDragOver(e);
      return;
    }
    if (state.nav === "files" && !state.query && isExternalFileDrag(e)) e.preventDefault();
  });
  mainEl.addEventListener("dragleave", function (e) {
    if (dragItems) {
      handleInternalDragLeave(e);
      return;
    }
    dragDepth = Math.max(0, dragDepth - 1);
    if (!dragDepth) dropOverlay.classList.remove("active");
  });
  mainEl.addEventListener("drop", function (e) {
    if (dragItems) {
      handleInternalDrop(e);
      return;
    }
    e.preventDefault();
    dragDepth = 0;
    dropOverlay.classList.remove("active");
    if (state.nav !== "files" || state.query) return;
    if (e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files.length) uploadFiles(e.dataTransfer.files);
  });
  document.addEventListener("dragend", clearDragState);

  // ---- New menu / dialogs ----
  var nameDialog = document.getElementById("name-dialog");
  var nameForm = document.getElementById("name-form");
  var nameInput = document.getElementById("name-input");
  var nameInputLabel = document.getElementById("name-input-label");
  var nameError = document.getElementById("name-error");
  var nameDialogTitle = document.getElementById("name-dialog-title");
  var nameDialogNote = document.getElementById("name-dialog-note");
  var nameMode = null; // "folder" | "rename"
  var actionTarget = null;
  var nameOpener = null;
  var moveOpener = null;
  var deleteOpener = null;

  function isUsableFocusTarget(el) {
    if (!el || el === document.body || typeof el.focus !== "function") return false;
    if (typeof el.isConnected === "boolean" && !el.isConnected) return false;
    if (el.disabled || el.hidden) return false;
    if (typeof el.closest === "function" && el.closest("[hidden]")) return false;
    return true;
  }
  function restoreDialogFocus(opener) {
    if (isUsableFocusTarget(opener)) {
      opener.focus();
      if (document.activeElement === opener) return;
    }
    if (mainEl && typeof mainEl.focus === "function") {
      mainEl.focus();
    }
  }
  if (nameDialog) {
    nameDialog.addEventListener("close", function () {
      if (nameDialog.open) return;
      var opener = nameOpener;
      nameOpener = null;
      restoreDialogFocus(opener);
    });
  }

  function guardDialogIme(dialog, input) {
    var composing = false;
    if (input) {
      input.addEventListener("compositionstart", function () { composing = true; });
      input.addEventListener("compositionend", function () { composing = false; });
      input.addEventListener("keydown", function (e) {
        if ((e.key === "Enter" || e.key === "Escape") && (composing || e.isComposing || e.keyCode === 229)) {
          e.preventDefault();
        }
      });
    }
    if (dialog) {
      dialog.addEventListener("cancel", function (e) {
        if (composing) e.preventDefault();
      });
    }
  }
  guardDialogIme(nameDialog, nameInput);

  function setNameError(message) {
    if (nameError) {
      nameError.textContent = message || "";
      nameError.hidden = !message;
    }
    if (typeof nameInput.setAttribute === "function") {
      if (message) nameInput.setAttribute("aria-invalid", "true");
      else if (typeof nameInput.removeAttribute === "function") nameInput.removeAttribute("aria-invalid");
    }
  }
  nameInput.addEventListener("input", function () { setNameError(""); });

  document.querySelectorAll("[data-close]").forEach(function (el) {
    el.addEventListener("click", function () { el.closest("dialog").close(); });
  });

  function openNewFolderDialog(trigger) {
    nameMode = "folder";
    nameOpener = trigger || document.activeElement;
    nameDialogTitle.textContent = t("newFolderTitle");
    nameDialogNote.hidden = true;
    nameInput.value = "";
    if (nameInputLabel) nameInputLabel.textContent = t("newFolderLabel");
    nameInput.setAttribute("aria-label", t("newFolderLabel"));
    setNameError("");
    nameDialog.showModal();
  }

  document.querySelectorAll("[data-new]").forEach(function (el) {
    el.addEventListener("click", function () {
      var mode = el.getAttribute("data-new");
      var trigger = menuAnchor;
      closeMenus(false);
      if (mode === "upload") { fileInput.click(); return; }
      openNewFolderDialog(trigger);
    });
  });

  var deleteDialog = document.getElementById("delete-dialog");
  var deleteBody = document.getElementById("delete-body");
  var deleteConfirm = document.getElementById("delete-confirm");
  if (deleteDialog) {
    deleteDialog.addEventListener("close", function () {
      if (deleteDialog.open) return;
      bulkActionPlan = null;
      var opener = deleteOpener;
      deleteOpener = null;
      restoreDialogFocus(opener);
    });
  }
  var cleanupDialog = document.getElementById("cleanup-dialog");
  if (cleanupDialog) {
    cleanupDialog.addEventListener("close", function () {
      if (cleanupDialog.open) return;
      cleanupTarget = null;
      cleanupVerified = null;
      var opener = cleanupOpener;
      cleanupOpener = null;
      restoreDialogFocus(opener);
    });
  }
  var folderResultDialog = document.getElementById("folder-result-dialog");
  if (folderResultDialog) {
    folderResultDialog.addEventListener("close", function () {
      if (folderResultDialog.open) return;
      var opener = folderResultOpener;
      folderResultOpener = null;
      restoreDialogFocus(opener);
    });
  }
  var moveDialog = document.getElementById("move-dialog");
  if (moveDialog) {
    moveDialog.addEventListener("close", function () {
      if (moveDialog.open) return;
      bulkActionPlan = null;
      var opener = moveOpener;
      moveOpener = null;
      restoreDialogFocus(opener);
    });
  }
  var moveForm = document.getElementById("move-form");
  var moveItemPrompt = document.getElementById("move-dialog-item");
  var moveDialogNote = document.getElementById("move-dialog-note");
  var moveFolderSelect = document.getElementById("move-folder");
  var moveCustomWrap = document.getElementById("move-custom-wrap");
  var moveCustomInput = document.getElementById("move-custom-input");
  var moveError = document.getElementById("move-error");
  var MOVE_CUSTOM = "__custom__";
  guardDialogIme(moveDialog, moveCustomInput);

  function knownFolders() {
    var seen = Object.create(null);
    state.files.forEach(function (f) {
      if (!f.path) return;
      var parts = f.path.split("/");
      var acc = "";
      for (var i = 0; i < parts.length - 1; i++) {
        if (!parts[i]) continue;
        acc += parts[i] + "/";
        seen[acc] = true;
      }
    });
    return Object.keys(seen).sort(function (a, b) {
      return a.localeCompare(b, lang === "ja" ? "ja" : undefined);
    });
  }
  function parentFolderOf(item) {
    if (item.type === "folder") {
      var trimmed = item.path.slice(0, -1);
      var folderSlash = trimmed.lastIndexOf("/");
      return folderSlash >= 0 ? trimmed.slice(0, folderSlash + 1) : "";
    }
    var slash = item.path.lastIndexOf("/");
    return slash >= 0 ? item.path.slice(0, slash + 1) : "";
  }
  function normalizeCustomFolder(raw) {
    var trimmed = raw.trim();
    if (!trimmed) return null;
    if (trimmed.charAt(0) === "/" || trimmed.indexOf("\\\\") >= 0 || /[\\u0000-\\u001f\\u007f]/.test(trimmed)) return false;
    var cleaned = trimmed.slice(-1) === "/" ? trimmed.slice(0, -1) : trimmed;
    var segments = cleaned.split("/");
    if (!segments.length) return false;
    for (var i = 0; i < segments.length; i++) {
      if (!segments[i] || segments[i] === "." || segments[i] === "..") return false;
    }
    return segments.join("/") + "/";
  }
  function setMoveError(message, field) {
    if (moveError) {
      moveError.textContent = message || "";
      moveError.hidden = !message;
    }
    [moveFolderSelect, moveCustomInput].forEach(function (el) {
      if (!el) return;
      if (message && el === field && typeof el.setAttribute === "function") el.setAttribute("aria-invalid", "true");
      else if (typeof el.removeAttribute === "function") el.removeAttribute("aria-invalid");
    });
    if (message && field && typeof field.focus === "function") field.focus();
  }
  function syncMoveCustom() {
    if (!moveCustomWrap || !moveFolderSelect) return;
    var custom = moveFolderSelect.value === MOVE_CUSTOM;
    moveCustomWrap.hidden = !custom;
    setMoveError("");
    if (custom && moveCustomInput && typeof moveCustomInput.focus === "function") moveCustomInput.focus();
  }
  if (moveFolderSelect) moveFolderSelect.addEventListener("change", syncMoveCustom);
  if (moveCustomInput) moveCustomInput.addEventListener("input", function () { setMoveError(""); });
  function openMoveDialog(item, trigger, preselectDest) {
    bulkActionPlan = null;
    moveOpener = trigger || document.activeElement;
    var currentParent = parentFolderOf(item);
    if (moveItemPrompt) moveItemPrompt.textContent = t("moveItemPrompt", { name: item.name });
    if (moveDialogNote) {
      if (item.type === "folder" && actionEntries) {
        moveDialogNote.textContent = t("moveFolderBody", { count: actionEntries.length });
        moveDialogNote.hidden = false;
      } else {
        moveDialogNote.hidden = true;
      }
    }
    if (moveFolderSelect) {
      moveFolderSelect.replaceChildren();
      var rootOpt = document.createElement("option");
      rootOpt.value = "";
      rootOpt.textContent = currentParent === "" ? t("moveCurrentSuffix", { label: t("home") }) : t("home");
      moveFolderSelect.appendChild(rootOpt);
      knownFolders().forEach(function (folder) {
        if (item.type === "folder" && folder.indexOf(item.path) === 0) return;
        var opt = document.createElement("option");
        opt.value = folder;
        opt.textContent = folder === currentParent ? t("moveCurrentSuffix", { label: folder }) : folder;
        moveFolderSelect.appendChild(opt);
      });
      var customOpt = document.createElement("option");
      customOpt.value = MOVE_CUSTOM;
      customOpt.textContent = t("moveCustomOption");
      moveFolderSelect.appendChild(customOpt);
      moveFolderSelect.value = typeof preselectDest === "string" ? preselectDest : currentParent;
    }
    if (moveCustomInput) moveCustomInput.value = "";
    if (moveCustomWrap) moveCustomWrap.hidden = true;
    setMoveError("");
    if (moveDialog) moveDialog.showModal();
  }
  function openBulkMoveDialog(plan, preselectDest, trigger) {
    actionTarget = null;
    actionEntries = null;
    bulkActionPlan = plan;
    moveOpener = trigger || document.activeElement;
    var totalEntries = 0;
    var parents = Object.create(null);
    var excludedPrefixes = [];
    plan.forEach(function (step) {
      totalEntries += step.entries ? step.entries.length : 1;
      parents[parentFolderOf(step.item)] = true;
      if (step.item.type === "folder") excludedPrefixes.push(step.item.path);
    });
    var parentKeys = Object.keys(parents);
    var commonParent = parentKeys.length === 1 ? parentKeys[0] : null;
    if (moveItemPrompt) moveItemPrompt.textContent = t("bulkMovePrompt", { count: plan.length });
    if (moveDialogNote) {
      moveDialogNote.textContent = t("bulkMoveNote", { count: totalEntries });
      moveDialogNote.hidden = false;
    }
    if (moveFolderSelect) {
      moveFolderSelect.replaceChildren();
      var rootOpt = document.createElement("option");
      rootOpt.value = "";
      rootOpt.textContent = commonParent === "" ? t("moveCurrentSuffix", { label: t("home") }) : t("home");
      moveFolderSelect.appendChild(rootOpt);
      knownFolders().forEach(function (folder) {
        for (var i = 0; i < excludedPrefixes.length; i++) {
          if (folder.indexOf(excludedPrefixes[i]) === 0) return;
        }
        var opt = document.createElement("option");
        opt.value = folder;
        opt.textContent = folder === commonParent ? t("moveCurrentSuffix", { label: folder }) : folder;
        moveFolderSelect.appendChild(opt);
      });
      var customOpt = document.createElement("option");
      customOpt.value = MOVE_CUSTOM;
      customOpt.textContent = t("moveCustomOption");
      moveFolderSelect.appendChild(customOpt);
      moveFolderSelect.value = typeof preselectDest === "string" ? preselectDest : (commonParent !== null ? commonParent : "");
    }
    if (moveCustomInput) moveCustomInput.value = "";
    if (moveCustomWrap) moveCustomWrap.hidden = true;
    setMoveError("");
    if (moveDialog) moveDialog.showModal();
  }

  itemMenu.querySelectorAll("[data-action]").forEach(function (el) {
    el.addEventListener("click", function () {
      var action = el.getAttribute("data-action");
      var item = menuTarget;
      var trigger = menuAnchor;
      closeMenus(false);
      if (!item || folderBusy || cleanupBusy) return;
      if (action === "open") { openItem(item, trigger); return; }
      if (action === "download") { download(item); return; }
      bulkActionPlan = null;
      actionEntries = item.type === "folder" ? folderSnapshot(item) : null;
      if (item.type === "folder" && !actionEntries) { folderUnavailable(); return; }
      actionTarget = item;
      if (action === "rename") {
        nameMode = "rename";
        nameOpener = trigger || document.activeElement;
        nameDialogTitle.textContent = t("renameTitle");
        if (item.type === "folder") {
          nameDialogNote.textContent = t("renameFolderBody", { count: actionEntries.length });
          nameDialogNote.hidden = false;
        } else {
          nameDialogNote.hidden = true;
        }
        nameInput.value = item.name;
        if (nameInputLabel) nameInputLabel.textContent = t("renameLabel");
        nameInput.setAttribute("aria-label", t("renameLabel"));
        setNameError("");
        nameDialog.showModal();
        var stemDot = item.type === "file" ? item.name.lastIndexOf(".") : -1;
        if (stemDot > 0 && typeof nameInput.setSelectionRange === "function") {
          if (typeof nameInput.focus === "function") nameInput.focus();
          nameInput.setSelectionRange(0, stemDot);
        } else {
          nameInput.select();
        }
      } else if (action === "move") {
        openMoveDialog(item, trigger);
      } else if (action === "delete") {
        deleteOpener = trigger || document.activeElement;
        deleteBody.textContent = item.type === "folder"
          ? t("deleteFolderBody", { name: item.name, count: actionEntries.length })
          : t("deleteBody", { name: item.name });
        deleteDialog.showModal();
      }
    });
  });

  if (moveForm) {
    moveForm.addEventListener("submit", function (e) {
      if (folderBusy) { e.preventDefault(); return; }
      var plan = bulkActionPlan;
      var item = actionTarget;
      if (!plan && !item) return;
      var usingCustom = moveFolderSelect && moveFolderSelect.value === MOVE_CUSTOM;
      var field = usingCustom ? moveCustomInput : moveFolderSelect;
      var destFolder = "";
      if (usingCustom) {
        var normalized = normalizeCustomFolder(moveCustomInput ? moveCustomInput.value : "");
        if (normalized === null) {
          e.preventDefault();
          setMoveError(t("movePathRequired"), moveCustomInput);
          return;
        }
        if (normalized === false) {
          e.preventDefault();
          setMoveError(t("movePathInvalid"), moveCustomInput);
          return;
        }
        destFolder = normalized;
      } else if (moveFolderSelect) {
        destFolder = moveFolderSelect.value;
      }
      if (plan) {
        var actionable = [];
        var destNames = Object.create(null);
        for (var i = 0; i < plan.length; i++) {
          var step = plan[i];
          var stepItem = step.item;
          if (parentFolderOf(stepItem) === destFolder) continue;
          if (stepItem.type === "folder") {
            var bulkDestPath = destFolder + stepItem.name + "/";
            if (bulkDestPath.indexOf(stepItem.path) === 0 || stepItem.path.indexOf(bulkDestPath) === 0) {
              e.preventDefault();
              setMoveError(t("moveIntoSelf"), field);
              return;
            }
          }
          var keyName = stepItem.name;
          if (destNames[keyName]) {
            e.preventDefault();
            setMoveError(t("bulkMoveCollision"), field);
            return;
          }
          destNames[keyName] = true;
          actionable.push(step);
        }
        if (!actionable.length) {
          e.preventDefault();
          setMoveError(t("moveSameFolder"), field);
          return;
        }
        setMoveError("");
        bulkActionPlan = null;
        runBulkOperation("move", actionable, destFolder);
        return;
      }
      if (destFolder === parentFolderOf(item)) {
        e.preventDefault();
        setMoveError(t("moveSameFolder"), field);
        return;
      }
      if (item.type === "folder") {
        var destFolderPath = destFolder + item.name + "/";
        if (destFolderPath.indexOf(item.path) === 0 || item.path.indexOf(destFolderPath) === 0) {
          e.preventDefault();
          setMoveError(t("moveIntoSelf"), field);
          return;
        }
        setMoveError("");
        runFolderOperation("rename", item, destFolderPath);
        return;
      }
      setMoveError("");
      if (!item.etag) { toast(t("errRevision")); load(); return; }
      api("/api/drive/move", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          source_path: item.path,
          destination_path: destFolder + item.name,
          source_etag: item.etag,
        }),
      }).then(checkMutationResponse).then(function () { toast(t("itemMoved")); load(); }).catch(mutationFailed);
    });
  }

  nameForm.addEventListener("submit", function (e) {
    if (folderBusy) { e.preventDefault(); return; }
    var name = nameInput.value.trim();
    if (!name) {
      e.preventDefault();
      setNameError(t("nameRequired"));
      nameInput.focus();
      return;
    }
    if (name.indexOf("/") >= 0) {
      e.preventDefault();
      setNameError(t("nameInvalid"));
      nameInput.focus();
      return;
    }
    if (name === "." || name === ".." || name.indexOf("\\\\") >= 0 || /[\\u0000-\\u001f\\u007f]/.test(name)) {
      e.preventDefault();
      setNameError(t("nameInvalidPath"));
      nameInput.focus();
      return;
    }
    setNameError("");
    if (nameMode === "folder") {
      api(fileUrl(state.path + name + "/"), {
        method: "PUT",
        headers: {
          "content-type": "application/x-directory",
          "if-none-match": "*",
        },
        body: "",
      }).then(function (r) {
        checkMutationResponse(r);
        if (state.nav !== "files" || state.query) {
          clearSelection(false);
          state.nav = "files";
          state.query = "";
          searchInput.value = "";
          syncUrl("push");
        }
        toast(t("folderCreated"));
        load();
      }).catch(mutationFailed);
      return;
    }
    // rename
    var item = actionTarget;
    if (!item || name === item.name) return;
    if (item.type === "folder") {
      var folderParent = item.path.slice(0, item.path.slice(0, -1).lastIndexOf("/") + 1);
      runFolderOperation("rename", item, folderParent + name + "/");
      return;
    }
    if (!item.etag) { toast(t("errRevision")); load(); return; }
    var parent = item.path.slice(0, item.path.lastIndexOf("/") + 1);
    // Existing server-side CAS move copies create-only, checks the exact source
    // revision, and compensates a stale-source copy. Never emulate it with an
    // unguarded browser copy/delete sequence.
    api("/api/drive/move", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({
        source_path: item.path,
        destination_path: parent + name,
        source_etag: item.etag,
      }),
    }).then(checkMutationResponse).then(function () { toast(t("itemRenamed")); load(); }).catch(mutationFailed);
  });

  deleteConfirm.addEventListener("click", function () {
    var plan = bulkActionPlan;
    var item = actionTarget;
    bulkActionPlan = null;
    deleteDialog.close();
    if (folderBusy) return;
    if (plan) {
      runBulkOperation("delete", plan);
      return;
    }
    if (!item) return;
    if (item.type === "folder") { runFolderOperation("delete", item); return; }
    if (!item.etag) { toast(t("errRevision")); load(); return; }
    api(fileUrl(item.path), {
      method: "DELETE",
      headers: { "if-match": item.etag },
    }).then(checkMutationResponse).then(function () { toast(t("itemDeleted")); load(); }).catch(mutationFailed);
  });

  // ---- Boot ----
  boot();
})();
</script>
</body>
</html>`;
}

// src/app-auth.ts
var SESSION_COOKIE = "takos_app_session";
var STATE_COOKIE = "takos_app_oauth_state";
var SESSION_MAX_AGE_SECONDS = 12 * 60 * 60;
var STATE_MAX_AGE_SECONDS = 10 * 60;
var MAX_SESSION_COOKIE_VALUE_BYTES = 3800;
function envValue(env, name) {
  const value = env[name];
  return typeof value === "string" && value.trim() !== "" ? value : undefined;
}
function appAuthRequired(env) {
  const value = envValue(env, "ALLOW_UNAUTHENTICATED_DRIVE");
  return !(value && ["1", "true", "yes"].includes(value.toLowerCase()));
}
function authConfig(env) {
  return {
    required: appAuthRequired(env),
    appUrl: envValue(env, "APP_URL"),
    redirectUri: env.OIDC_REDIRECT_URI,
    issuer: envValue(env, "OIDC_ISSUER_URL"),
    clientId: envValue(env, "OIDC_CLIENT_ID"),
    clientSecret: envValue(env, "OIDC_CLIENT_SECRET"),
    sessionSecret: envValue(env, "APP_SESSION_SECRET"),
    workspaceId: envValue(env, "APP_WORKSPACE_ID"),
    capsuleId: envValue(env, "APP_CAPSULE_ID")
  };
}
function canonicalBareHttpsOrigin(value, name) {
  if (!value)
    throw new Error(`${name} is required`);
  let url;
  try {
    url = new URL(value);
  } catch {
    throw new Error(`${name} must be a bare HTTPS origin`);
  }
  if (url.protocol !== "https:" || url.username !== "" || url.password !== "" || url.pathname !== "/" && url.pathname !== "" || url.search !== "" || url.hash !== "") {
    throw new Error(`${name} must be a bare HTTPS origin`);
  }
  return url.origin;
}
function authMissing(env) {
  const config = authConfig(env);
  if (!config.required)
    return [];
  const requiredValues = [
    ["OIDC_ISSUER_URL", config.issuer],
    ["OIDC_CLIENT_ID", config.clientId],
    ["APP_SESSION_SECRET", config.sessionSecret]
  ];
  const missing = requiredValues.flatMap(([name, value]) => value ? [] : [name]);
  if (!config.appUrl && config.redirectUri === undefined)
    missing.unshift("APP_URL");
  return missing;
}
function appAuthMisconfigured(env) {
  const missing = authMissing(env);
  if (missing.length > 0) {
    return Response.json({ error: "app_auth_not_configured", missing }, { status: 503 });
  }
  if (!appAuthRequired(env))
    return null;
  const config = authConfig(env);
  const invalid = [];
  for (const [name, value] of [["OIDC_ISSUER_URL", config.issuer]]) {
    try {
      canonicalBareHttpsOrigin(value, name);
    } catch {
      invalid.push(name);
    }
  }
  if (config.appUrl !== undefined) {
    try {
      canonicalBareHttpsOrigin(config.appUrl, "APP_URL");
    } catch {
      invalid.push("APP_URL");
    }
  }
  if (!invalid.includes("APP_URL")) {
    try {
      callbackUrl(env);
    } catch {
      invalid.push(config.redirectUri !== undefined ? "OIDC_REDIRECT_URI" : "APP_URL");
    }
  }
  return invalid.length > 0 ? Response.json({ error: "app_auth_not_configured", invalid }, { status: 503 }) : null;
}
function base64Url(bytes) {
  let binary = "";
  for (const byte of bytes)
    binary += String.fromCharCode(byte);
  return btoa(binary).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
}
function parseBase64UrlJson(value) {
  try {
    const padded = value.replaceAll("-", "+").replaceAll("_", "/").padEnd(Math.ceil(value.length / 4) * 4, "=");
    const binary = atob(padded);
    const bytes = Uint8Array.from(binary, (char) => char.charCodeAt(0));
    return JSON.parse(new TextDecoder().decode(bytes));
  } catch {
    return null;
  }
}
async function sign(value, secret) {
  const key = await crypto.subtle.importKey("raw", new TextEncoder().encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["sign"]);
  const signature = await crypto.subtle.sign("HMAC", key, new TextEncoder().encode(value));
  return base64Url(new Uint8Array(signature));
}
async function timingSafeEqual(a, b) {
  const [da, db] = await Promise.all([
    crypto.subtle.digest("SHA-256", new TextEncoder().encode(a)),
    crypto.subtle.digest("SHA-256", new TextEncoder().encode(b))
  ]);
  const ba = new Uint8Array(da);
  const bb = new Uint8Array(db);
  let diff = ba.length ^ bb.length;
  for (let i = 0;i < ba.length && i < bb.length; i++)
    diff |= ba[i] ^ bb[i];
  return diff === 0;
}
async function seal(value, secret, purpose) {
  const payload = base64Url(new TextEncoder().encode(JSON.stringify(value)));
  return `${payload}.${await sign(`${purpose}.${payload}`, secret)}`;
}
async function unseal(token, secret, purpose) {
  const [payload, signature] = token.split(".");
  if (!payload || !signature)
    return null;
  const expected = await sign(`${purpose}.${payload}`, secret);
  if (!await timingSafeEqual(expected, signature))
    return null;
  return parseBase64UrlJson(payload);
}
function sessionContext(env) {
  const config = authConfig(env);
  return new TextEncoder().encode(JSON.stringify([
    "takos-storage-session-v2",
    config.issuer,
    config.clientId,
    config.capsuleId
  ])).buffer;
}
async function sessionKey(secret) {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(`takos-storage-session-v2:${secret}`));
  return crypto.subtle.importKey("raw", digest, "AES-GCM", false, [
    "encrypt",
    "decrypt"
  ]);
}
async function sealAppSession(session, env) {
  const iv = crypto.getRandomValues(new Uint8Array(12));
  const ciphertext = await crypto.subtle.encrypt({ name: "AES-GCM", iv, additionalData: sessionContext(env) }, await sessionKey(authConfig(env).sessionSecret), new TextEncoder().encode(JSON.stringify(session)));
  const bytes = new Uint8Array(iv.length + ciphertext.byteLength);
  bytes.set(iv);
  bytes.set(new Uint8Array(ciphertext), iv.length);
  return `v2.${base64Url(bytes)}`;
}
async function openAppSession(raw, env) {
  try {
    const encoded = raw.slice(3).replaceAll("-", "+").replaceAll("_", "/");
    const binary = atob(encoded.padEnd(Math.ceil(encoded.length / 4) * 4, "="));
    const bytes = Uint8Array.from(binary, (char) => char.charCodeAt(0));
    const plaintext = await crypto.subtle.decrypt({
      name: "AES-GCM",
      iv: bytes.slice(0, 12),
      additionalData: sessionContext(env)
    }, await sessionKey(authConfig(env).sessionSecret), bytes.slice(12));
    return JSON.parse(new TextDecoder().decode(plaintext));
  } catch {
    return null;
  }
}
function randomToken() {
  return base64Url(crypto.getRandomValues(new Uint8Array(32)));
}
async function sha256Base64Url(value) {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(value));
  return base64Url(new Uint8Array(digest));
}
function parseCookie(header, name) {
  if (!header)
    return null;
  for (const part of header.split(";")) {
    const [rawName, ...rest] = part.trim().split("=");
    if (rawName === name)
      return rest.join("=") || null;
  }
  return null;
}
function cookieHeader(request, name, value, maxAge) {
  const secure = new URL(request.url).protocol === "https:" ? "; Secure" : "";
  return `${name}=${value}; Path=/; HttpOnly; SameSite=Lax; Max-Age=${maxAge}${secure}`;
}
function clearCookie(request, name) {
  const secure = new URL(request.url).protocol === "https:" ? "; Secure" : "";
  return `${name}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0${secure}`;
}
function hasControlChar(value) {
  for (let i = 0;i < value.length; i++) {
    const code = value.charCodeAt(i);
    if (code <= 31 || code === 127)
      return true;
  }
  return false;
}
function safeReturnTo(value) {
  if (!value || !value.startsWith("/") || value.startsWith("//"))
    return "/";
  if (value.includes("\\") || hasControlChar(value))
    return "/";
  try {
    const base = "https://app.invalid";
    const u = new URL(value, base);
    if (u.origin !== base)
      return "/";
    return u.pathname + u.search + u.hash;
  } catch {
    return "/";
  }
}
function callbackUrl(env) {
  const config = authConfig(env);
  if (config.redirectUri !== undefined) {
    const url = new URL(config.redirectUri);
    if (url.protocol !== "https:" || url.username || url.password || url.pathname !== "/api/auth/callback/takos" || url.search || url.hash || config.redirectUri !== url.href || url.href !== `${url.origin}/api/auth/callback/takos` || config.appUrl && canonicalBareHttpsOrigin(config.appUrl, "APP_URL") !== url.origin) {
      throw new Error("OIDC_REDIRECT_URI must match the registered HTTPS app callback");
    }
    return url.href;
  }
  const origin = canonicalBareHttpsOrigin(config.appUrl, "APP_URL");
  return new URL("/api/auth/callback/takos", origin).toString();
}
function issuerUrl(env, path) {
  const origin = canonicalBareHttpsOrigin(authConfig(env).issuer, "OIDC_ISSUER_URL");
  return new URL(path, origin).toString();
}
async function exchangeCode(env, code, codeVerifier) {
  const config = authConfig(env);
  const tokenEndpoint = issuerUrl(env, "/oauth/token");
  const body = new URLSearchParams({
    grant_type: "authorization_code",
    code,
    client_id: config.clientId,
    redirect_uri: callbackUrl(env),
    code_verifier: codeVerifier
  });
  if (config.clientSecret)
    body.set("client_secret", config.clientSecret);
  const res = await fetch(tokenEndpoint, {
    method: "POST",
    redirect: "manual",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body
  });
  if (!res.ok)
    throw new Error(`OAuth token exchange failed: ${res.status}`);
  const payload = await res.json();
  if (!payload.access_token) {
    throw new Error("OAuth token response missing access_token");
  }
  return payload.access_token;
}
function normalizeWorkspaceIds(value) {
  if (!Array.isArray(value))
    return [];
  const seen = new Set;
  for (const entry of value) {
    if (typeof entry === "string" && entry.trim() !== "") {
      seen.add(entry);
    } else if (entry && typeof entry === "object") {
      const record = entry;
      const candidate = record.workspace_id;
      if (typeof candidate === "string" && candidate.trim() !== "") {
        seen.add(candidate);
      }
    }
  }
  return [...seen];
}
function parseAppClaims(value) {
  if (value === undefined)
    return {};
  if (!value || typeof value !== "object" || Array.isArray(value))
    return null;
  const claims = value;
  if (!(("capsule_id" in claims) || ("app_role" in claims)))
    return {};
  if (typeof claims.capsule_id !== "string" || claims.capsule_id.trim() === "" || claims.app_role !== undefined && claims.app_role !== "owner" && claims.app_role !== "member") {
    return null;
  }
  return {
    capsuleId: claims.capsule_id,
    ...claims.app_role !== undefined ? { appRole: claims.app_role } : {}
  };
}

class UserInfoError extends Error {
  status;
  constructor(status) {
    super(`OAuth userinfo failed: ${status}`);
    this.status = status;
  }
}
async function fetchUserInfo(env, accessToken) {
  const userinfoEndpoint = issuerUrl(env, "/oauth/userinfo");
  const res = await fetch(userinfoEndpoint, {
    redirect: "manual",
    signal: AbortSignal.timeout(1e4),
    headers: { Authorization: `Bearer ${accessToken}` }
  });
  if (!res.ok)
    throw new UserInfoError(res.status);
  const body = await res.json();
  const sub = body.user?.id ?? body.sub;
  if (!sub)
    throw new Error("OAuth userinfo response missing subject");
  const workspaceIds = normalizeWorkspaceIds(body.workspace_memberships);
  const nestedWorkspaceId = body.takosumi?.workspace_id;
  const expectedWorkspaceId = authConfig(env).workspaceId;
  const legacyRole = body.takosumi?.role;
  const validLegacyRole = legacyRole === undefined || typeof legacyRole === "string" && ["owner", "admin", "member", "viewer"].includes(legacyRole);
  const legacyMember = expectedWorkspaceId !== undefined && nestedWorkspaceId === expectedWorkspaceId && validLegacyRole && (workspaceIds.includes(expectedWorkspaceId) || legacyRole !== undefined);
  if (typeof nestedWorkspaceId === "string" && nestedWorkspaceId.trim() !== "" && !workspaceIds.includes(nestedWorkspaceId)) {
    workspaceIds.push(nestedWorkspaceId);
  }
  return {
    sub,
    name: body.user?.name ?? body.name,
    workspaceIds,
    legacyMember,
    appClaims: authConfig(env).capsuleId ? parseAppClaims(body.takosumi) : {}
  };
}
async function readAppSession(env, request) {
  const config = authConfig(env);
  if (!config.sessionSecret)
    return null;
  const raw = parseCookie(request.headers.get("Cookie"), SESSION_COOKIE);
  if (!raw || raw.length > MAX_SESSION_COOKIE_VALUE_BYTES)
    return null;
  const modern = raw.startsWith("v2.");
  const session = modern ? await openAppSession(raw, env) : await unseal(raw, config.sessionSecret, "session");
  if (!session || typeof session.sub !== "string" || session.sub === "" || typeof session.exp !== "number" || session.exp <= Math.floor(Date.now() / 1000)) {
    return null;
  }
  return { session, modern };
}
async function getAppSession(env, request) {
  const stored = await readAppSession(env, request);
  if (!stored)
    return null;
  const session = stored.session;
  return {
    sub: session.sub,
    name: session.name,
    workspaceIds: session.workspaceIds,
    capsuleId: session.capsuleId,
    appRole: session.appRole,
    exp: session.exp
  };
}
function sessionAccessDenied(env, session) {
  const config = authConfig(env);
  if (config.capsuleId) {
    if (session.capsuleId !== config.capsuleId || session.appRole !== undefined && session.appRole !== "owner" && session.appRole !== "member") {
      return Response.json({ error: "app_access_denied" }, { status: 403 });
    }
    return null;
  }
  const memberships = Array.isArray(session.workspaceIds) ? session.workspaceIds : [];
  if (config.workspaceId && !memberships.includes(config.workspaceId)) {
    return Response.json({ error: "workspace_membership_required" }, { status: 403 });
  }
  return null;
}
function staleCapsuleSession(env, request, session) {
  if (authConfig(env).capsuleId && session.capsuleId === undefined) {
    return Response.json({ error: "reauthentication_required" }, {
      status: 401,
      headers: { "Set-Cookie": clearCookie(request, SESSION_COOKIE) }
    });
  }
  return null;
}
function cookieMutationDenied(env, request) {
  if (["GET", "HEAD", "OPTIONS"].includes(request.method))
    return null;
  const origin = request.headers.get("origin");
  if (origin === null) {
    if (request.headers.get("sec-fetch-site") === "same-origin")
      return null;
  } else {
    try {
      const candidate = new URL(origin);
      if (candidate.origin === new URL(callbackUrl(env)).origin && !candidate.username && !candidate.password && candidate.pathname === "/" && !candidate.search && !candidate.hash)
        return null;
    } catch {}
  }
  return Response.json({ error: "csrf_forbidden" }, { status: 403 });
}
async function requireAppAuth(env, request) {
  const config = authConfig(env);
  if (!config.required)
    return null;
  const misconfigured = appAuthMisconfigured(env);
  if (misconfigured)
    return misconfigured;
  const stored = await readAppSession(env, request);
  if (!stored)
    return Response.json({ error: "unauthorized" }, { status: 401 });
  const crossOrigin = cookieMutationDenied(env, request);
  if (crossOrigin)
    return crossOrigin;
  const { session, modern } = stored;
  const stale = staleCapsuleSession(env, request, session);
  if (stale)
    return stale;
  const denied = sessionAccessDenied(env, session);
  if (denied)
    return denied;
  if (!config.capsuleId)
    return null;
  const membershipRequired = () => Response.json({ error: "app_membership_required" }, { status: 403 });
  if (!modern || typeof session.accessToken !== "string" || !session.accessToken) {
    return membershipRequired();
  }
  try {
    const user = await fetchUserInfo(env, session.accessToken);
    if (user.sub !== session.sub || !user.appClaims || user.appClaims.capsuleId !== config.capsuleId || user.appClaims.capsuleId !== session.capsuleId || user.appClaims.appRole !== "owner" && user.appClaims.appRole !== "member" && !user.legacyMember)
      return membershipRequired();
    return null;
  } catch (error) {
    if (error instanceof UserInfoError && error.status === 401) {
      return Response.json({ error: "reauthentication_required" }, {
        status: 401,
        headers: { "Set-Cookie": clearCookie(request, SESSION_COOKIE) }
      });
    }
    return membershipRequired();
  }
}
async function handleAuthRoute(request, env) {
  const url = new URL(request.url);
  const config = authConfig(env);
  if (url.pathname === "/api/auth/me" && request.method === "GET") {
    if (!config.required)
      return Response.json({ required: false });
    const misconfigured = appAuthMisconfigured(env);
    if (misconfigured)
      return misconfigured;
    const session = await getAppSession(env, request);
    if (!session)
      return Response.json({ error: "unauthorized" }, { status: 401 });
    const stale = staleCapsuleSession(env, request, session);
    if (stale)
      return stale;
    const denied = sessionAccessDenied(env, session);
    if (denied)
      return denied;
    return Response.json({
      required: true,
      sub: session.sub,
      name: session.name ?? null,
      ...session.capsuleId !== undefined ? { authenticated: true } : {}
    });
  }
  if (url.pathname === "/api/auth/logout" && request.method === "POST") {
    const crossOrigin = config.required ? cookieMutationDenied(env, request) : null;
    if (crossOrigin)
      return crossOrigin;
    return new Response(JSON.stringify({ success: true }), {
      headers: {
        "Content-Type": "application/json",
        "Set-Cookie": clearCookie(request, SESSION_COOKIE)
      }
    });
  }
  if (url.pathname === "/api/auth/login" && request.method === "GET") {
    const misconfigured = appAuthMisconfigured(env);
    if (misconfigured)
      return misconfigured;
    if (!config.required) {
      return Response.redirect(new URL("/", url).toString(), 302);
    }
    const codeVerifier = randomToken();
    const state = {
      state: randomToken(),
      codeVerifier,
      returnTo: safeReturnTo(url.searchParams.get("return_to")),
      exp: Math.floor(Date.now() / 1000) + STATE_MAX_AGE_SECONDS
    };
    const authUrl = new URL(issuerUrl(env, "/oauth/authorize"));
    authUrl.searchParams.set("response_type", "code");
    authUrl.searchParams.set("client_id", config.clientId);
    authUrl.searchParams.set("redirect_uri", callbackUrl(env));
    authUrl.searchParams.set("scope", "openid profile email");
    authUrl.searchParams.set("state", state.state);
    authUrl.searchParams.set("code_challenge", await sha256Base64Url(codeVerifier));
    authUrl.searchParams.set("code_challenge_method", "S256");
    return new Response(null, {
      status: 302,
      headers: {
        Location: authUrl.toString(),
        "Set-Cookie": cookieHeader(request, STATE_COOKIE, await seal(state, config.sessionSecret, "state"), STATE_MAX_AGE_SECONDS)
      }
    });
  }
  if (url.pathname === "/api/auth/callback/takos" && request.method === "GET") {
    const misconfigured = appAuthMisconfigured(env);
    if (misconfigured)
      return misconfigured;
    const code = url.searchParams.get("code");
    const returnedState = url.searchParams.get("state");
    const stateCookie = parseCookie(request.headers.get("Cookie"), STATE_COOKIE);
    const state = stateCookie ? await unseal(stateCookie, config.sessionSecret, "state") : null;
    if (!code || !returnedState || !state || state.state !== returnedState || state.exp <= Math.floor(Date.now() / 1000)) {
      return Response.json({ error: "invalid_oauth_state" }, {
        status: 400,
        headers: { "Set-Cookie": clearCookie(request, STATE_COOKIE) }
      });
    }
    let accessToken;
    try {
      accessToken = await exchangeCode(env, code, state.codeVerifier);
    } catch {
      return Response.json({ error: "oauth_exchange_failed" }, {
        status: 502,
        headers: { "Set-Cookie": clearCookie(request, STATE_COOKIE) }
      });
    }
    let user;
    try {
      user = await fetchUserInfo(env, accessToken);
    } catch {
      return Response.json({ error: "oauth_userinfo_failed" }, {
        status: 502,
        headers: { "Set-Cookie": clearCookie(request, STATE_COOKIE) }
      });
    }
    if (user.appClaims === null) {
      return Response.json({ error: "invalid_app_claim" }, { status: 403 });
    }
    const sessionData = {
      sub: user.sub,
      name: user.name,
      workspaceIds: user.appClaims.capsuleId !== undefined ? config.workspaceId && user.workspaceIds.includes(config.workspaceId) ? [config.workspaceId] : [] : user.workspaceIds,
      ...user.appClaims,
      exp: Math.floor(Date.now() / 1000) + SESSION_MAX_AGE_SECONDS
    };
    const denied = sessionAccessDenied(env, sessionData);
    if (denied)
      return denied;
    const session = sessionData.capsuleId !== undefined ? await sealAppSession({ ...sessionData, accessToken }, env) : await seal(sessionData, config.sessionSecret, "session");
    if (session.length > MAX_SESSION_COOKIE_VALUE_BYTES) {
      return Response.json({ error: "session_too_large" }, {
        status: 502,
        headers: { "Set-Cookie": clearCookie(request, STATE_COOKIE) }
      });
    }
    const headers = new Headers({ Location: safeReturnTo(state.returnTo) });
    headers.append("Set-Cookie", clearCookie(request, STATE_COOKIE));
    headers.append("Set-Cookie", cookieHeader(request, SESSION_COOKIE, session, SESSION_MAX_AGE_SECONDS));
    return new Response(null, { status: 302, headers });
  }
  return null;
}

// src/drive-delete-recovery.ts
class PendingDeletionError extends Error {
  code;
  status;
  constructor(code, status) {
    super(code);
    this.code = code;
    this.status = status;
    this.name = "PendingDeletionError";
  }
}
async function pendingDeletionRevision(path, object) {
  if (!isValidDrivePath(path) || !isDriveDeletionTombstone(object) || object.size !== 36 || !exactContentEtag(object.httpEtag))
    return null;
  const bytes = new TextEncoder().encode(JSON.stringify(["takos-storage.pending-delete.v1", path, object.httpEtag]));
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes));
  return Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("");
}
async function checkedMarkerEtag(bucket, path, expectedRevision) {
  const object = await bucket.get(DRIVE_PREFIX + path);
  if (!object)
    throw new PendingDeletionError("not_found", 404);
  let etag;
  try {
    if (!isDriveDeletionTombstone(object))
      throw new PendingDeletionError("not_pending_deletion", 409);
    const current = await pendingDeletionRevision(path, object);
    if (!current)
      throw new PendingDeletionError("cleanup_requires_operator_review", 409);
    if (current !== expectedRevision)
      throw new PendingDeletionError("revision_conflict", 412);
    const bytes = new Uint8Array(await object.arrayBuffer());
    const nonce = new TextDecoder().decode(bytes);
    if (bytes.byteLength !== 36 || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu.test(nonce)) {
      throw new PendingDeletionError("cleanup_requires_operator_review", 409);
    }
    etag = object.httpEtag;
  } finally {
    await object.body.cancel().catch(() => {
      return;
    });
  }
  return etag;
}
async function inspectPendingDeletion(bucket, path, expectedRevision) {
  await checkedMarkerEtag(bucket, path, expectedRevision);
}
async function finishPendingDeletion(bucket, path, expectedRevision) {
  const etag = await checkedMarkerEtag(bucket, path, expectedRevision);
  await deleteDriveObject(bucket, path, etag);
}

// src/drive.ts
var FILE_ROUTE = "/api/drive/file/";
var MOVE_ROUTE = "/api/drive/move";
var LIST_LIMIT = 1000;
var MAX_CURSOR_LENGTH = 4096;
var MAX_MOVE_REQUEST_BYTES = 8 * 1024;
var DOWNLOAD_HEADERS = {
  "content-type": "application/octet-stream",
  "x-content-type-options": "nosniff",
  "content-security-policy": "default-src 'none'; sandbox",
  "referrer-policy": "no-referrer"
};
function downloadHeaders(path, contentType) {
  const headers = new Headers(DOWNLOAD_HEADERS);
  const filename = path.slice(path.lastIndexOf("/") + 1);
  headers.set("content-disposition", `attachment; filename*=UTF-8''${encodeURIComponent(filename)}`);
  headers.set("x-takos-storage-content-type", contentType);
  return headers;
}
function json(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json; charset=utf-8" }
  });
}
function drivePath(pathname) {
  try {
    const path = decodeURIComponent(pathname.slice(FILE_ROUTE.length));
    return isValidDrivePath(path) ? path : null;
  } catch {
    return null;
  }
}
function writePrecondition(request, options = {}) {
  const ifMatch = request.headers.get("if-match");
  const ifNoneMatch = request.headers.get("if-none-match");
  if (ifMatch === null && ifNoneMatch === null && options.createOnlyByDefault) {
    return { onlyIf: new Headers({ "if-none-match": "*" }) };
  }
  if (ifMatch === null === (ifNoneMatch === null)) {
    return {
      response: json({ error: "one_write_precondition_required" }, ifMatch === null ? 428 : 400)
    };
  }
  if (ifNoneMatch !== null && ifNoneMatch.trim() !== "*") {
    return { response: json({ error: "invalid_if_none_match" }, 400) };
  }
  if (ifMatch !== null && exactContentEtag(ifMatch) === null) {
    return { response: json({ error: "invalid_if_match" }, 400) };
  }
  const onlyIf = new Headers;
  if (ifMatch !== null)
    onlyIf.set("if-match", ifMatch.trim());
  else
    onlyIf.set("if-none-match", "*");
  return { onlyIf };
}
function operationError(error) {
  const status = error.code === "not_found" ? 404 : error.code === "too_large" ? 413 : error.code === "revision_conflict" ? 412 : 409;
  return json({ error: error.code }, status);
}
async function handleDriveRoute(request, env) {
  const url = new URL(request.url);
  if (!url.pathname.startsWith("/api/drive/"))
    return null;
  const unauthorized = await requireAppAuth(env, request);
  if (unauthorized)
    return unauthorized;
  if (url.pathname === "/api/drive/cleanup") {
    const inspect = request.method === "GET";
    if (!inspect && request.method !== "POST")
      return json({ error: "method_not_allowed" }, 405);
    let input;
    if (inspect) {
      input = {
        path: url.searchParams.get("path"),
        cleanup_revision: url.searchParams.get("cleanup_revision")
      };
    } else {
      const bounded = await boundedRequestBody(request, MAX_MOVE_REQUEST_BYTES);
      if (!bounded.ok)
        return json({ error: bounded.error }, bounded.status);
      try {
        input = await new Response(bounded.body).json();
      } catch (error) {
        return json({
          error: error instanceof RequestBodyTooLargeError ? "request_too_large" : "invalid_json"
        }, error instanceof RequestBodyTooLargeError ? 413 : 400);
      } finally {
        await bounded.dispose();
      }
    }
    if (!input || typeof input !== "object" || Array.isArray(input))
      return json({ error: "invalid_cleanup" }, 400);
    const { path, cleanup_revision: revision } = input;
    if (typeof path !== "string" || !isValidDrivePath(path) || typeof revision !== "string" || !/^[0-9a-f]{64}$/u.test(revision)) {
      return json({ error: "invalid_cleanup" }, 400);
    }
    try {
      if (inspect) {
        await inspectPendingDeletion(env.BUCKET, path, revision);
        return json({
          ok: true,
          recoverable: true,
          path,
          cleanup_revision: revision
        });
      }
      await finishPendingDeletion(env.BUCKET, path, revision);
      return json({ ok: true, path });
    } catch (error) {
      if (error instanceof PendingDeletionError)
        return json({ error: error.code }, error.status);
      if (error instanceof DriveOperationError)
        return operationError(error);
      return json({ error: "cleanup_incomplete", reconciliation_required: true }, 503);
    }
  }
  if (url.pathname === "/api/drive/folder") {
    if (request.method !== "POST")
      return json({ error: "method_not_allowed" }, 405);
    const bounded = await boundedRequestBody(request, MAX_FOLDER_REQUEST_BYTES);
    if (!bounded.ok)
      return json({ error: bounded.error }, bounded.status);
    let input;
    try {
      input = await new Response(bounded.body).json();
    } catch (error) {
      return json({
        error: error instanceof RequestBodyTooLargeError ? "request_too_large" : "invalid_json"
      }, error instanceof RequestBodyTooLargeError ? 413 : 400);
    } finally {
      await bounded.dispose();
    }
    try {
      const result = await performFolderOperation(env.BUCKET, parseFolderOperation(input));
      return json(result, result.ok ? 200 : 409);
    } catch (error) {
      if (error instanceof FolderOperationError)
        return json({ error: error.code }, error.status);
      throw error;
    }
  }
  if (url.pathname === "/api/drive/list") {
    if (request.method !== "GET")
      return json({ error: "method_not_allowed" }, 405);
    const cursor = url.searchParams.get("cursor");
    if (cursor !== null && (cursor.length === 0 || cursor.length > MAX_CURSOR_LENGTH)) {
      return json({ error: "invalid_cursor" }, 400);
    }
    const listing = await env.BUCKET.list({
      prefix: DRIVE_PREFIX,
      limit: LIST_LIMIT,
      include: ["customMetadata"],
      ...cursor ? { cursor } : {}
    });
    const pending = await Promise.all(listing.objects.filter(isDriveDeletionTombstone).map(async (object) => {
      const path = object.key.slice(DRIVE_PREFIX.length);
      return {
        path,
        cleanup_revision: await pendingDeletionRevision(path, object)
      };
    }));
    return json({
      files: listing.objects.filter((object) => !isDriveDeletionTombstone(object)).map((object) => ({
        path: object.key.slice(DRIVE_PREFIX.length),
        size: object.size,
        uploaded: object.uploaded,
        etag: object.httpEtag ?? null
      })),
      truncated: listing.truncated,
      ...pending.length ? { pending_deletions: pending } : {},
      ...listing.truncated && listing.cursor ? { cursor: listing.cursor } : {}
    });
  }
  if (url.pathname === MOVE_ROUTE) {
    if (request.method !== "POST")
      return json({ error: "method_not_allowed" }, 405);
    const bounded = await boundedRequestBody(request, MAX_MOVE_REQUEST_BYTES);
    if (!bounded.ok)
      return json({ error: bounded.error }, bounded.status);
    let input;
    try {
      input = await new Response(bounded.body).json();
    } catch (error) {
      if (error instanceof RequestBodyTooLargeError) {
        return json({ error: "request_too_large" }, 413);
      }
      return json({ error: "invalid_json" }, 400);
    } finally {
      await bounded.dispose();
    }
    if (typeof input !== "object" || input === null || Array.isArray(input) || typeof input.source_path !== "string" || typeof input.destination_path !== "string" || typeof input.source_etag !== "string") {
      return json({ error: "invalid_move" }, 400);
    }
    const {
      source_path: sourcePath,
      destination_path: destinationPath,
      source_etag: sourceEtag
    } = input;
    const expectedSourceEtag = exactContentEtag(sourceEtag);
    if (!isValidDrivePath(sourcePath, { allowFolder: false }) || !isValidDrivePath(destinationPath, { allowFolder: false }) || expectedSourceEtag === null || sourcePath === destinationPath) {
      return json({ error: "invalid_move" }, 400);
    }
    try {
      const moved = await moveDriveObject(env.BUCKET, sourcePath, destinationPath, expectedSourceEtag, MAX_STORED_OBJECT_BYTES);
      return json({
        ok: true,
        source_path: sourcePath,
        destination_path: destinationPath,
        size: moved.size
      });
    } catch (error) {
      if (error instanceof DriveOperationError)
        return operationError(error);
      throw error;
    }
  }
  if (!url.pathname.startsWith(FILE_ROUTE)) {
    return json({ error: "not_found" }, 404);
  }
  const path = drivePath(url.pathname);
  if (path === null)
    return json({ error: "invalid_path" }, 400);
  const key = DRIVE_PREFIX + path;
  if (request.method === "GET" || request.method === "HEAD") {
    let object;
    let body = null;
    try {
      if (request.method === "HEAD") {
        object = await headDriveObject(env.BUCKET, path);
      } else {
        object = await getDriveObject(env.BUCKET, path);
        body = object.body;
      }
    } catch (error) {
      if (error instanceof DriveOperationError)
        return operationError(error);
      throw error;
    }
    const headers = downloadHeaders(path, storedContentType(object.httpMetadata?.contentType));
    if (object.httpEtag)
      headers.set("etag", object.httpEtag);
    return new Response(body, { status: 200, headers });
  }
  if (request.method === "PUT") {
    const precondition = writePrecondition(request);
    if ("response" in precondition)
      return precondition.response;
    const contentType = storedContentType(request.headers.get("content-type"));
    const body = await boundedRequestBody(request, undefined, env.BUCKET.acceptsUnknownLength);
    if (!body.ok)
      return json({ error: body.error }, body.status);
    try {
      const object = await env.BUCKET.put(key, body.body, {
        httpMetadata: { contentType },
        onlyIf: precondition.onlyIf
      });
      if (!object)
        return json({ error: "precondition_failed" }, 412);
      return json({ ok: true, path }, 201);
    } catch (error) {
      if (error instanceof RequestBodyTooLargeError) {
        return json({ error: "object_too_large" }, 413);
      }
      throw error;
    } finally {
      await body.dispose();
    }
  }
  if (request.method === "DELETE") {
    if (path.endsWith("/")) {
      return json({ error: "folder_operation_unsupported" }, 400);
    }
    const ifMatch = exactContentEtag(request.headers.get("if-match"));
    if (!request.headers.has("if-match")) {
      return json({ error: "if_match_required" }, 428);
    }
    if (!ifMatch)
      return json({ error: "invalid_if_match" }, 400);
    try {
      await deleteDriveObject(env.BUCKET, path, ifMatch);
      return json({ ok: true, path });
    } catch (error) {
      if (error instanceof DriveOperationError)
        return operationError(error);
      throw error;
    }
  }
  return json({ error: "method_not_allowed" }, 405);
}

// src/interface-oauth-auth.ts
var MAX_USERINFO_BYTES = 64 * 1024;
var MAX_INTERFACE_BEARER_LENGTH = 8192;
var MAX_EVIDENCE_ID_LENGTH = 512;
var INTERFACE_TOKEN_PREFIX = "taksrv_";
var INTERFACE_PERMISSION_PATTERN = /^[\x21\x23-\x5b\x5d-\x7e]{1,256}$/u;
function appSharedNamespace(evidence, expectedCapsuleId) {
  const authority = evidence.app_data;
  if (!boundedId(expectedCapsuleId) || !isRecord(authority))
    return null;
  const keys = [
    "contract",
    "namespace_id",
    "consumer_capsule_id",
    "provider_capsule_id",
    "ownership_epoch",
    "provider_ownership_epoch",
    "app_role",
    "interface_link_id",
    "interface_link_generation",
    "interface_binding_generation",
    "interface_generation"
  ];
  if (Object.keys(authority).length !== keys.length || Object.keys(authority).some((key) => !keys.includes(key)) || authority.contract !== "takosumi.interface-app-data/v1" || typeof authority.namespace_id !== "string" || !/^appd_[0-9a-f]{64}$/u.test(authority.namespace_id) || !boundedId(authority.consumer_capsule_id) || authority.provider_capsule_id !== expectedCapsuleId || !boundedId(authority.interface_link_id) || authority.app_role !== "owner" && authority.app_role !== "member" || [authority.ownership_epoch, authority.provider_ownership_epoch].some((epoch) => !Number.isSafeInteger(epoch) || epoch < 0) || [
    authority.interface_link_generation,
    authority.interface_binding_generation,
    authority.interface_generation
  ].some((generation) => !Number.isSafeInteger(generation) || generation <= 0)) {
    return null;
  }
  return authority.namespace_id;
}
function isRecord(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
function boundedId(value) {
  return typeof value === "string" && value.length > 0 && value.length <= MAX_EVIDENCE_ID_LENGTH && value === value.trim() && !/\s/u.test(value);
}
function validPermission(value) {
  return typeof value === "string" && INTERFACE_PERMISSION_PATTERN.test(value);
}
function userInfoEndpoint(issuerUrl) {
  if (!issuerUrl?.trim())
    return null;
  try {
    const issuer = new URL(issuerUrl);
    if (issuer.protocol !== "https:" || issuer.username !== "" || issuer.password !== "" || issuer.search !== "" || issuer.hash !== "") {
      return null;
    }
    return new URL("/oauth/userinfo", issuer.origin);
  } catch {
    return null;
  }
}
function canonicalResourceUri(value) {
  try {
    const resource = new URL(value);
    if (resource.protocol !== "https:" || resource.username !== "" || resource.password !== "" || resource.search !== "" || resource.hash !== "") {
      return null;
    }
    return resource.href;
  } catch {
    return null;
  }
}
function requestTargetsResource(request, resourceUri) {
  try {
    const requestUrl = new URL(request.url);
    const resourceUrl = new URL(resourceUri);
    const resourcePath = resourceUrl.pathname.replace(/\/$/u, "");
    return requestUrl.origin === resourceUrl.origin && (requestUrl.pathname === resourcePath || requestUrl.pathname.startsWith(`${resourcePath}/`));
  } catch {
    return false;
  }
}
function hasValidInterfaceOAuthConfiguration(input) {
  return userInfoEndpoint(input.issuerUrl) !== null && canonicalResourceUri(input.audience ?? "") !== null && (input.workspaceId === undefined || boundedId(input.workspaceId)) && (input.capsuleId === undefined ? boundedId(input.workspaceId) : boundedId(input.capsuleId));
}
async function readBoundedJson(response) {
  const contentLength = response.headers.get("content-length");
  if (contentLength && Number(contentLength) > MAX_USERINFO_BYTES)
    return null;
  const reader = response.body?.getReader();
  if (!reader)
    return null;
  const chunks = [];
  let total = 0;
  for (;; ) {
    const { done, value } = await reader.read();
    if (done)
      break;
    if (!value)
      continue;
    total += value.byteLength;
    if (total > MAX_USERINFO_BYTES) {
      await reader.cancel();
      return null;
    }
    chunks.push(value);
  }
  const body = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    body.set(chunk, offset);
    offset += chunk.byteLength;
  }
  try {
    return JSON.parse(new TextDecoder().decode(body));
  } catch {
    return null;
  }
}
async function authorizeInterfaceOAuthBearer(request, token, expectedPermission, options) {
  const endpoint = userInfoEndpoint(options.issuerUrl);
  const expectedAudience = canonicalResourceUri(options.expectedAudience);
  const expectedWorkspaceId = options.expectedWorkspaceId?.trim();
  const expectedCapsuleId = options.expectedCapsuleId?.trim();
  if (!endpoint || !expectedAudience || options.expectedWorkspaceId !== undefined && !boundedId(expectedWorkspaceId) || (options.expectedCapsuleId === undefined ? !boundedId(expectedWorkspaceId) : !boundedId(expectedCapsuleId)) || !validPermission(expectedPermission) || !requestTargetsResource(request, expectedAudience) || !token.startsWith(INTERFACE_TOKEN_PREFIX) || token.length <= INTERFACE_TOKEN_PREFIX.length || token.length > MAX_INTERFACE_BEARER_LENGTH || token !== token.trim() || /\s/u.test(token)) {
    return null;
  }
  try {
    const response = await (options.fetchImpl ?? fetch)(endpoint, {
      method: "GET",
      headers: {
        accept: "application/json",
        authorization: `Bearer ${token}`
      },
      redirect: "manual",
      signal: AbortSignal.timeout(1e4)
    });
    if (response.status !== 200)
      return null;
    const claims = await readBoundedJson(response);
    if (!isRecord(claims) || !isRecord(claims.takosumi))
      return null;
    const evidence = claims.takosumi;
    const namespace = claims.token_use === "interface_app_data" && options.allowAppShared ? appSharedNamespace(evidence, expectedCapsuleId) : null;
    if (claims.token_use !== "interface_oauth" && namespace === null || claims.token_use === "interface_oauth" && evidence.app_data !== undefined || !boundedId(claims.sub) || claims.aud !== expectedAudience || claims.scope !== expectedPermission || evidence.workspace_id !== undefined && !boundedId(evidence.workspace_id) || !boundedId(evidence.capsule_id) || expectedWorkspaceId !== undefined && evidence.workspace_id !== undefined && evidence.workspace_id !== expectedWorkspaceId || (expectedCapsuleId !== undefined ? evidence.capsule_id !== expectedCapsuleId : evidence.workspace_id !== expectedWorkspaceId) || !boundedId(evidence.interface_id) || !boundedId(evidence.interface_binding_id) || !Number.isSafeInteger(evidence.interface_resolved_revision) || evidence.interface_resolved_revision <= 0) {
      return null;
    }
    return {
      subject: claims.sub,
      ...boundedId(evidence.workspace_id) ? { workspaceId: evidence.workspace_id } : {},
      capsuleId: evidence.capsule_id,
      interfaceId: evidence.interface_id,
      interfaceBindingId: evidence.interface_binding_id,
      interfaceResolvedRevision: evidence.interface_resolved_revision,
      audience: expectedAudience,
      permission: expectedPermission,
      ...namespace === null ? {} : { appSharedNamespace: namespace }
    };
  } catch {
    return null;
  }
}
async function verifyInterfaceOAuthBearer(request, token, expectedPermission, options) {
  return await authorizeInterfaceOAuthBearer(request, token, expectedPermission, options) !== null;
}

// src/mcp.ts
var MAX_STORAGE_FILE_BYTES = 50 * 1024 * 1024;
var MAX_MCP_REQUEST_BYTES = 70 * 1024 * 1024;
var MAX_PATH_BYTES = 1024;
var MAX_CURSOR_LENGTH2 = 4096;
var DEFAULT_LIST_LIMIT = 100;
var MAX_LIST_LIMIT = 1000;
var MCP_PROTOCOL_VERSION = "2025-03-26";

class ToolInputError extends Error {
}
function isRecord2(value) {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
function jsonRpcResult(id, result) {
  return Response.json({ jsonrpc: "2.0", id: id ?? null, result });
}
function jsonRpcError(id, code, message) {
  return Response.json({
    jsonrpc: "2.0",
    id: id ?? null,
    error: { code, message }
  });
}
function toolResult(value) {
  return {
    content: [{ type: "text", text: JSON.stringify(value, null, 2) }],
    structuredContent: value
  };
}
function toolError(message) {
  return {
    content: [{ type: "text", text: message }],
    isError: true
  };
}
function requiredString(args, name) {
  const value = args[name];
  if (typeof value !== "string" || value.length === 0) {
    throw new ToolInputError(`${name} must be a non-empty string`);
  }
  return value;
}
function optionalString(args, name) {
  const value = args[name];
  if (value === undefined)
    return;
  if (typeof value !== "string") {
    throw new ToolInputError(`${name} must be a string`);
  }
  return value;
}
function expectedEtag(args, name, required = false) {
  const value = args[name];
  if (value === undefined && !required)
    return;
  const etag = exactContentEtag(value);
  if (etag === null) {
    throw new ToolInputError(`${name} must be one strong quoted ETag from a file read or info call`);
  }
  return etag;
}
function filePath(value, options = {}) {
  if (value === "" && options.allowEmpty)
    return "";
  if (value === "" || value.startsWith("/") || value.startsWith("\\") || value.includes("\\") || /[\u0000-\u001f\u007f]/.test(value) || new TextEncoder().encode(value).byteLength > MAX_PATH_BYTES) {
    throw new ToolInputError("path must be a valid drive-relative path");
  }
  const segments = value.split("/");
  const finalEmpty = segments[segments.length - 1] === "";
  const checked = finalEmpty ? segments.slice(0, -1) : segments;
  if (checked.length === 0 || checked.some((segment) => segment === "" || segment === "." || segment === "..")) {
    throw new ToolInputError("path must not contain empty, '.' or '..' segments");
  }
  return value;
}
function requiredFilePath(args, name) {
  const path = filePath(requiredString(args, name));
  if (path.endsWith("/")) {
    throw new ToolInputError(`${name} must identify a file, not a prefix`);
  }
  return path;
}
function encodingArg(args) {
  const value = args.encoding ?? "text";
  if (value !== "text" && value !== "base64") {
    throw new ToolInputError("encoding must be 'text' or 'base64'");
  }
  return value;
}
function contentTypeArg(args, encoding) {
  const value = args.content_type;
  if (value === undefined) {
    return encoding === "text" ? "text/plain; charset=utf-8" : "application/octet-stream";
  }
  if (typeof value !== "string" || value.length === 0 || value.length > 255 || /[\r\n\u0000]/.test(value)) {
    throw new ToolInputError("content_type must be a valid media type string");
  }
  return value;
}
function bytesToBase64(bytes) {
  const chunkSize = 3 * 8192;
  const encoded = [];
  for (let offset = 0;offset < bytes.length; offset += chunkSize) {
    const chunk = bytes.subarray(offset, offset + chunkSize);
    encoded.push(btoa(String.fromCharCode(...chunk)));
  }
  return encoded.join("");
}
function base64ToBytes(value) {
  const normalized = /[\r\n\t ]/.test(value) ? value.replace(/[\r\n\t ]/g, "") : value;
  if (normalized.length === 0)
    return new Uint8Array;
  if (normalized.length > Math.ceil(MAX_STORAGE_FILE_BYTES / 3) * 4 || normalized.length % 4 === 1 || !/^[A-Za-z0-9+/]*={0,2}$/.test(normalized)) {
    throw new ToolInputError("content is not valid base64 or exceeds 50 MiB");
  }
  const padding = normalized.endsWith("==") ? 2 : normalized.endsWith("=") ? 1 : 0;
  const decodedLength = Math.floor(normalized.length * 3 / 4) - padding;
  if (decodedLength > MAX_STORAGE_FILE_BYTES) {
    throw new ToolInputError("file exceeds the 50 MiB limit");
  }
  const output = new Uint8Array(decodedLength);
  const chunkSize = 4 * 8192;
  let outputOffset = 0;
  try {
    for (let offset = 0;offset < normalized.length; offset += chunkSize) {
      const binary = atob(normalized.slice(offset, offset + chunkSize));
      for (let index = 0;index < binary.length; index++) {
        output[outputOffset++] = binary.charCodeAt(index);
      }
    }
  } catch {
    throw new ToolInputError("content is not valid base64");
  }
  if (outputOffset !== decodedLength) {
    throw new ToolInputError("content is not valid base64");
  }
  return output;
}
function contentBytes(args, encoding) {
  const content = args.content;
  if (typeof content !== "string") {
    throw new ToolInputError("content must be a string");
  }
  const bytes = encoding === "base64" ? base64ToBytes(content) : new TextEncoder().encode(content);
  if (bytes.byteLength > MAX_STORAGE_FILE_BYTES) {
    throw new ToolInputError("file exceeds the 50 MiB limit");
  }
  return bytes;
}
function uploadedAt(object) {
  return object.uploaded instanceof Date ? object.uploaded.toISOString() : String(object.uploaded);
}
function objectMetadata(object, path) {
  return {
    path,
    size: object.size,
    uploaded: uploadedAt(object),
    content_type: object.httpMetadata?.contentType ?? "application/octet-stream",
    etag: object.httpEtag ?? null
  };
}
async function getDriveObject2(env, path) {
  return getDriveObject(env.BUCKET, path);
}
var READ_ONLY = {
  readOnlyHint: true,
  destructiveHint: false,
  idempotentHint: true,
  openWorldHint: false
};
var tools = [
  {
    name: "storage_file_list",
    description: "List user files in Takos Storage. Paths are relative to the isolated drive root.",
    inputSchema: {
      type: "object",
      properties: {
        prefix: {
          type: "string",
          description: "Optional drive-relative path prefix. Empty lists the drive root."
        },
        limit: {
          type: "integer",
          minimum: 1,
          maximum: MAX_LIST_LIMIT,
          description: `Maximum results for this page. Default: ${DEFAULT_LIST_LIMIT}.`
        },
        cursor: {
          type: "string",
          description: "Opaque next_cursor returned by a previous list call."
        }
      },
      additionalProperties: false
    },
    annotations: READ_ONLY,
    handle: async (args, env) => {
      const prefix = filePath(optionalString(args, "prefix") ?? "", {
        allowEmpty: true
      });
      const rawLimit = args.limit ?? DEFAULT_LIST_LIMIT;
      if (typeof rawLimit !== "number" || !Number.isInteger(rawLimit) || rawLimit < 1 || rawLimit > MAX_LIST_LIMIT) {
        throw new ToolInputError(`limit must be an integer from 1 to ${MAX_LIST_LIMIT}`);
      }
      const cursor = optionalString(args, "cursor");
      if (cursor !== undefined && (cursor.length === 0 || cursor.length > MAX_CURSOR_LENGTH2)) {
        throw new ToolInputError("cursor is invalid");
      }
      const listing = await env.BUCKET.list({
        prefix: DRIVE_PREFIX + prefix,
        limit: rawLimit,
        include: ["customMetadata"],
        ...cursor ? { cursor } : {}
      });
      return {
        files: listing.objects.filter((object) => object.key.startsWith(DRIVE_PREFIX) && !isDriveDeletionTombstone(object)).map((object) => ({
          path: object.key.slice(DRIVE_PREFIX.length),
          size: object.size,
          uploaded: uploadedAt(object)
        })),
        truncated: listing.truncated,
        next_cursor: listing.truncated ? listing.cursor ?? null : null
      };
    }
  },
  {
    name: "storage_file_read",
    description: "Read a user file from Takos Storage as UTF-8 text or base64.",
    inputSchema: {
      type: "object",
      properties: {
        path: { type: "string", description: "Drive-relative file path." },
        encoding: {
          type: "string",
          enum: ["text", "base64"],
          description: "Response encoding. Default: text."
        }
      },
      required: ["path"],
      additionalProperties: false
    },
    annotations: READ_ONLY,
    handle: async (args, env) => {
      const path = requiredFilePath(args, "path");
      const encoding = encodingArg(args);
      const object = await getDriveObject2(env, path);
      if (object.size > MAX_STORAGE_FILE_BYTES) {
        throw new ToolInputError("file exceeds the 50 MiB limit");
      }
      const buffer = await object.arrayBuffer();
      if (buffer.byteLength > MAX_STORAGE_FILE_BYTES) {
        throw new ToolInputError("file exceeds the 50 MiB limit");
      }
      let content;
      if (encoding === "base64") {
        content = bytesToBase64(new Uint8Array(buffer));
      } else {
        try {
          content = new TextDecoder("utf-8", { fatal: true }).decode(buffer);
        } catch {
          throw new ToolInputError("file is not valid UTF-8; read it with encoding=base64");
        }
      }
      return { ...objectMetadata(object, path), encoding, content };
    }
  },
  {
    name: "storage_file_write",
    description: "Create a user file, or replace the exact content ETag observed by a read/info call. Omit expected_etag for create-only. The maximum decoded size is 50 MiB.",
    inputSchema: {
      type: "object",
      properties: {
        path: { type: "string", description: "Drive-relative file path." },
        content: {
          type: "string",
          description: "Text or base64-encoded file content."
        },
        encoding: {
          type: "string",
          enum: ["text", "base64"],
          description: "Input encoding. Default: text."
        },
        content_type: {
          type: "string",
          description: "Optional media type to store."
        },
        expected_etag: {
          type: "string",
          description: "Exact quoted content ETag from a read/info call. Omit to create only; required to replace an existing file."
        }
      },
      required: ["path", "content"],
      additionalProperties: false
    },
    annotations: {
      readOnlyHint: false,
      destructiveHint: true,
      idempotentHint: true,
      openWorldHint: false
    },
    handle: async (args, env) => {
      const path = requiredFilePath(args, "path");
      const encoding = encodingArg(args);
      const bytes = contentBytes(args, encoding);
      const contentType = contentTypeArg(args, encoding);
      const etag = expectedEtag(args, "expected_etag");
      const onlyIf = new Headers(etag === undefined ? { "if-none-match": "*" } : { "if-match": etag });
      const written = await env.BUCKET.put(DRIVE_PREFIX + path, bytes.buffer, {
        httpMetadata: { contentType },
        onlyIf
      });
      if (!written) {
        throw new ToolInputError("file already exists or its ETag changed; read it before retrying");
      }
      return {
        ok: true,
        path,
        size: bytes.byteLength,
        content_type: contentType,
        etag: written.httpEtag ?? null
      };
    }
  },
  {
    name: "storage_file_info",
    description: "Get metadata for a user file in Takos Storage.",
    inputSchema: {
      type: "object",
      properties: {
        path: { type: "string", description: "Drive-relative file path." }
      },
      required: ["path"],
      additionalProperties: false
    },
    annotations: READ_ONLY,
    handle: async (args, env) => {
      const path = requiredFilePath(args, "path");
      return objectMetadata(await getDriveObject2(env, path), path);
    }
  },
  {
    name: "storage_file_delete",
    description: "Delete the exact file content ETag observed by a read/info call.",
    inputSchema: {
      type: "object",
      properties: {
        path: { type: "string", description: "Drive-relative file path." },
        expected_etag: {
          type: "string",
          description: "Exact quoted content ETag from a read/info call."
        }
      },
      required: ["path", "expected_etag"],
      additionalProperties: false
    },
    annotations: {
      readOnlyHint: false,
      destructiveHint: true,
      idempotentHint: true,
      openWorldHint: false
    },
    handle: async (args, env) => {
      const path = requiredFilePath(args, "path");
      const etag = expectedEtag(args, "expected_etag", true);
      await deleteDriveObject(env.BUCKET, path, etag);
      return { ok: true, path };
    }
  },
  {
    name: "storage_file_move",
    description: "Move an observed file content ETag. Destinations are create-only unless overwrite=true and an expected_destination_etag is supplied. A partial failure requires reading both paths before retrying.",
    inputSchema: {
      type: "object",
      properties: {
        source_path: {
          type: "string",
          description: "Existing drive-relative file path."
        },
        destination_path: {
          type: "string",
          description: "New drive-relative file path."
        },
        expected_source_etag: {
          type: "string",
          description: "Exact quoted source content ETag from a read/info call."
        },
        overwrite: {
          type: "boolean",
          description: "Replace an existing destination. Default: false."
        },
        expected_destination_etag: {
          type: "string",
          description: "Exact quoted destination content ETag; required only with overwrite=true."
        }
      },
      required: ["source_path", "destination_path", "expected_source_etag"],
      allOf: [
        {
          if: {
            properties: { overwrite: { const: true } },
            required: ["overwrite"]
          },
          then: { required: ["expected_destination_etag"] }
        }
      ],
      additionalProperties: false
    },
    annotations: {
      readOnlyHint: false,
      destructiveHint: true,
      idempotentHint: false,
      openWorldHint: false
    },
    handle: async (args, env) => {
      const sourcePath = requiredFilePath(args, "source_path");
      const destinationPath = requiredFilePath(args, "destination_path");
      if (sourcePath === destinationPath) {
        throw new ToolInputError("source_path and destination_path must differ");
      }
      const overwrite = args.overwrite ?? false;
      if (typeof overwrite !== "boolean") {
        throw new ToolInputError("overwrite must be a boolean");
      }
      const sourceEtag = expectedEtag(args, "expected_source_etag", true);
      const destinationEtag = expectedEtag(args, "expected_destination_etag", overwrite);
      if (!overwrite && destinationEtag !== undefined) {
        throw new ToolInputError("expected_destination_etag requires overwrite=true");
      }
      const moved = await moveDriveObject(env.BUCKET, sourcePath, destinationPath, sourceEtag, MAX_STORAGE_FILE_BYTES, overwrite ? { expectedDestinationEtag: destinationEtag } : undefined);
      return {
        ok: true,
        source_path: sourcePath,
        destination_path: destinationPath,
        size: moved.size
      };
    }
  }
];
var toolMap = new Map(tools.map((tool) => [tool.name, tool]));
async function constantTimeEqual(left, right) {
  const [leftDigest, rightDigest] = await Promise.all([
    crypto.subtle.digest("SHA-256", new TextEncoder().encode(left)),
    crypto.subtle.digest("SHA-256", new TextEncoder().encode(right))
  ]);
  const leftBytes = new Uint8Array(leftDigest);
  const rightBytes = new Uint8Array(rightDigest);
  let different = leftBytes.length ^ rightBytes.length;
  for (let index = 0;index < leftBytes.length; index++) {
    different |= leftBytes[index] ^ rightBytes[index];
  }
  return different === 0;
}
async function authorize(request, env, interfaceUserInfoFetch) {
  const configured = env.PUBLISHED_MCP_AUTH_TOKEN?.trim();
  const base = env.APP_URL?.trim() || new URL(request.url).origin;
  let audience = "";
  try {
    if (!base)
      throw new Error("APP_URL is required");
    audience = new URL("/mcp", `${base.replace(/\/$/u, "")}/`).href;
  } catch {}
  const interfaceOAuthConfigured = hasValidInterfaceOAuthConfiguration({
    issuerUrl: env.OIDC_ISSUER_URL,
    audience,
    workspaceId: env.APP_WORKSPACE_ID,
    capsuleId: env.APP_CAPSULE_ID
  });
  if (!configured && !interfaceOAuthConfigured) {
    return Response.json({ error: "MCP bearer authentication is not configured" }, { status: 503 });
  }
  const match = /^Bearer[ \t]+(.+)$/i.exec(request.headers.get("authorization") ?? "");
  const token = match?.[1]?.trim();
  if (!token) {
    return Response.json({ error: "Unauthorized" }, { status: 401 });
  }
  if (configured && await constantTimeEqual(token, configured))
    return null;
  if (interfaceOAuthConfigured && await verifyInterfaceOAuthBearer(request, token, "mcp.invoke", {
    issuerUrl: env.OIDC_ISSUER_URL,
    expectedAudience: audience,
    expectedWorkspaceId: env.APP_WORKSPACE_ID,
    expectedCapsuleId: env.APP_CAPSULE_ID,
    ...interfaceUserInfoFetch ? { fetchImpl: interfaceUserInfoFetch } : {}
  })) {
    return null;
  }
  return Response.json({ error: "Unauthorized" }, { status: 401 });
}
async function readBoundedBody(request) {
  const contentLength = request.headers.get("content-length");
  if (contentLength && Number(contentLength) > MAX_MCP_REQUEST_BYTES)
    return null;
  const reader = request.body?.getReader();
  if (!reader)
    return "";
  const decoder = new TextDecoder;
  let body = "";
  let total = 0;
  for (;; ) {
    const { done, value } = await reader.read();
    if (done)
      break;
    if (!value)
      continue;
    total += value.byteLength;
    if (total > MAX_MCP_REQUEST_BYTES) {
      await reader.cancel();
      return null;
    }
    body += decoder.decode(value, { stream: true });
  }
  body += decoder.decode();
  return body;
}
async function handleMcpRoute(request, env, interfaceUserInfoFetch) {
  const url = new URL(request.url);
  if (url.pathname !== "/mcp")
    return null;
  const origin = request.headers.get("origin");
  if (origin && origin !== url.origin) {
    return Response.json({ error: "mcp_origin_forbidden" }, { status: 403 });
  }
  if (request.method === "OPTIONS") {
    return new Response(null, {
      status: 204,
      headers: { Allow: "POST, OPTIONS" }
    });
  }
  if (request.method !== "POST") {
    return Response.json({ error: "MCP Streamable HTTP requests must use POST" }, { status: 405, headers: { Allow: "POST, OPTIONS" } });
  }
  const denied = await authorize(request, env, interfaceUserInfoFetch);
  if (denied)
    return denied;
  const bodyText = await readBoundedBody(request);
  if (bodyText === null)
    return jsonRpcError(null, -32600, "Request body too large");
  let body;
  try {
    body = JSON.parse(bodyText);
  } catch {
    return jsonRpcError(null, -32700, "Parse error");
  }
  if (!isRecord2(body) || body.jsonrpc !== "2.0" || typeof body.method !== "string") {
    return jsonRpcError(isRecord2(body) ? body.id : null, -32600, "Invalid Request");
  }
  const id = body.id;
  if (body.method === "initialize") {
    return jsonRpcResult(id, {
      protocolVersion: MCP_PROTOCOL_VERSION,
      capabilities: { tools: { listChanged: false } },
      serverInfo: { name: "takos-storage", version: "0.2.4" }
    });
  }
  if (body.method === "notifications/initialized") {
    return new Response(null, { status: 204 });
  }
  if (body.method === "tools/list") {
    return jsonRpcResult(id, {
      tools: tools.map(({ name, description, inputSchema, annotations }) => ({
        name,
        description,
        inputSchema,
        annotations
      }))
    });
  }
  if (body.method !== "tools/call") {
    return jsonRpcError(id, -32601, "Method not found");
  }
  if (!isRecord2(body.params) || typeof body.params.name !== "string") {
    return jsonRpcError(id, -32602, "Invalid params");
  }
  const tool = toolMap.get(body.params.name);
  if (!tool)
    return jsonRpcError(id, -32602, `Unknown tool: ${body.params.name}`);
  const args = isRecord2(body.params.arguments) ? body.params.arguments : {};
  try {
    return jsonRpcResult(id, toolResult(await tool.handle(args, env)));
  } catch (error) {
    if (error instanceof DriveOperationError) {
      return jsonRpcResult(id, toolError(`${error.code}: ${error.message}`));
    }
    if (error instanceof ToolInputError) {
      return jsonRpcResult(id, toolError(error.message));
    }
    return jsonRpcError(id, -32603, error instanceof Error ? error.message : "Internal error");
  }
}

// public/icons/takos-storage.svg
var takos_storage_default = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 128 128" role="img" aria-labelledby="title desc">
  <title id="title">Takos Storage</title>
  <desc id="desc">A simple object storage service icon.</desc>
  <rect width="128" height="128" rx="28" fill="#f6f7fb"/>
  <path d="M32 42c0-8 14-14 32-14s32 6 32 14v44c0 8-14 14-32 14s-32-6-32-14V42Z" fill="#1d4ed8"/>
  <path d="M96 42c0 8-14 14-32 14s-32-6-32-14 14-14 32-14 32 6 32 14Z" fill="#60a5fa"/>
  <path d="M96 64c0 8-14 14-32 14s-32-6-32-14" fill="none" stroke="#bfdbfe" stroke-width="8" stroke-linecap="round"/>
  <path d="M96 84c0 8-14 14-32 14s-32-6-32-14" fill="none" stroke="#bfdbfe" stroke-width="8" stroke-linecap="round"/>
</svg>
`;

// public/manifest.webmanifest
var manifest_default = `{
  "id": "/",
  "name": "Takos Storage",
  "short_name": "Storage",
  "description": "Files, folders and previews on your own object storage.",
  "lang": "en",
  "start_url": "/",
  "scope": "/",
  "display": "standalone",
  "theme_color": "#f6f8fc",
  "background_color": "#f6f8fc",
  "icons": [
    {
      "src": "/icons/icon-192.png",
      "sizes": "192x192",
      "type": "image/png",
      "purpose": "any"
    },
    {
      "src": "/icons/icon-512.png",
      "sizes": "512x512",
      "type": "image/png",
      "purpose": "any"
    },
    {
      "src": "/icons/icon-maskable-512.png",
      "sizes": "512x512",
      "type": "image/png",
      "purpose": "maskable"
    }
  ]
}
`;

// src/web-app-icons.generated.ts
var WEB_APP_ICONS = {
  "/apple-touch-icon.png": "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",
  "/icons/icon-192.png": "iVBORw0KGgoAAAANSUhEUgAAAMAAAADACAYAAABS3GwHAAASB0lEQVR4nO3da3Bc5X0G8P9Z7cq7K18kbBFfqCVjmmBCGwEB2g5g+Qv+0hnstDPpjNNEnmmmKb3YJJ/SdorptM2nBLsX2gyd2unEnWSmjc1Mv5gvloFeCDGY1MGEApac2AZkI/myF+3t5P+sfMyy2tWe3T27Z99znt/Mat8jeSSB3+e81/Pakh6QydijIoURERm3bRkUS8a0rPB5a1TIYPaU/h3qS9lyyrJkTkuTItHpRMKaEp/5EoCFCl/cWpLSuP4C4/prjAqFkD1laxgiEpkU6TvhRyC0/nWHbduD2WzxMVvsCRFUeqJFJi2xDsXjfc9ZloWWouM6HgDc7UuSf1L/wyaEyAXtBs+JZR+NSOypTrcKHQtALmeP5Yv5Paz41A7tMRzqZBA8DwC6Ouls/mlWfPISgpCMx57wumvkaQDS2dweu2Tt05H+oF4SeQpdIyti70vG+w/opSc8CUC5n2/nj2g6x/SSqKO0l3EqYsV2etEtajsAqfnCDinaB3nXp25CayB91u6BZdGjetmytgKQTuef1u+wV4tE/rBlfzIZe0JLLWkpANoEcaBLPaOdAXLTAShX/kz+uP6wMb0k6glaL08lE7FtVpMhaCoA+kNY+alnaf1sOgSuA6DfnJWfep7W06ZC4DoAqUzuIPv8ZAKMCQYS/bu12JClr4Z0tme//sk9WiQygy0HdHZor5aW1DAAmOe3SvYRLRIZxY5YOxutEywZgIUV3sJrXOQiE2GxLGJF71lqxXjJAKTSOa381pgWiYyEQfFAsv8eLdZUNwDpbG6v2NbTWiQym2U/kYz379fSIjUDoKnRKc/CWXZ9KAjQFUomopusGlOjNQOgsz5H9Cs7tEgUCDo1+h2dGp2QKosCgCe5CsXCa1okChRLopuqB8SLAqALXod0wetLWiQKlFqtwMcCgGlPWwpntUgUSNWtwMcCwLs/BV11K3AzAJj5yWQLs1okCqzqGaGbAchkChO22Ae1SBRo2svZnUhED4my9FWGrc76Ni5EwTeJLdP6vhAADn4pbJzB8I0AFCZsdn8oRJxuUDkAnP2hsNEbfnk2qByAdCZ3VjMxKkShYU8lE/2bLPb/KawwDtAA5MdtkeN6TRQq2v3ZZqUy+X1aeFKviULFFnnKSvOBdworWw5YugA2KSJb9UUUNicYAAozBIBToBRW9pQGIG9riSiUGAAKNQbAA+/PFeXltwtaEjlzoSjpvEhGX1fyEf3MgpJlSSzZr6XG8umcROyP/lpWxUqSiIkk9bVlfZ9+RuTBO6LyicGFMrWOAWiCU9FPThflStaSTElXUPpj0hf7qKJ3UzFfEsnlJRGxZVXclvtG+hiMJjEAS3jhjZz8j1b46SuW5PuiEotH9bO9L58tSKxYkJFVtvy6BuKRu9y1PGHEAFTAHf7ff5iTn7yvd9f+ft/u7F5DS9GXy8mnPyHy2w/0s4WoEPoAVFZ6GYjrhxBIZRmGG0IbgOdemZfjb5UklwhJpa+jP5OVbZ+MyGP3L9Or8AldAP7h+YycumROf75bMG4YW1OQP3w0oVfhEZoAsOK7E7YgBD4AmMk5fFIHgQPhbOJbVUzNy677IoGfQQp0AJ78j7TMWOG4k3XKsJ2Rp34rqaVgCmQATp/Ly9+dKPKu7xG0Bn+8tU/u3qhL0QETuACUuzz/1xeYOfxegbWEXb9SDFyXKFABYOXvrCCGIDABwILWXxwTVv4OQwj+crsEZgEtMAH48nfnXe+2pPZgt+qzX1imJfMFIgB/fywtb6Q429NNdw1k5I+2mz87FIgA/P73dcaHXZ+uQlfo2583vxtkfAD+9YWs/O+lYDTHpvm1NfPyxUfM3ktlfAD2HM5IPuQb2vwSy2TlwC6zu57GB4CDX/9ggezbv2v2zcf4ADz+A6N/feM98zlLP5qLAaC2MAA+++K/ZGX5IAfBfpj7ICP/9hWzp0KND8DOb12VdaMrtETddnHqmhz56kotmcv4ADz01Yvyqw+t1RJ1249fek9e+tY6LZnL+AB86vPvyNbPjUqUC2FdVdCFsBM/mJKffn+zXpkrEAFYv2m5bHngVr2ibjnzww/kwtnrDIDfEAB4cPsGDoa75PrcvLx87LyWhAHwmxOAWH9EfuM3N7Ir1GHo+vz3f56TfK6kVwyA75wAwIqhfrl323qGoENQ+V89fkGuzeb0agED4LPKAABD0Bm1Kj8wAD6rDgAkBqJy1wPDMnhrQq+oXVjw+vF/vX+z21OJAfBZrQA4br97SDZ9ekhL1KqzP5mVd0/Paqk2BsBnSwUA0CX65NhqtgZNwl3/rVOXF3V5qjEAPmsUAAfWCtAaxAdiekX1ZFN5eeu1yzJzPq1XjTEAPnMbAAeDUBsqPro7WNxqBgPgs2YD4Bi6NS7rNq0I/UY6bGi7ePaazH6Q1avmMQA+azUADiygDW9IypoNA/o+oJ8JvpnzKbmkL3Rzas3sNIMB8Fm7AahUGYYhHTQHZS0Bc/izOqj1qtJXYgB85mUAqmEGaWg4oTNIcVkx2G/MuAH9+WtzOZ3JycrsTKbhTE47GACfdTIA1dBCLNcgoHWI62JbIhmV5UPLfGspcGe/PjsvmXRBK32hfJe/rhXfyzt8IwyAz7oZgHqcYMCKQQ2EXiMUaDUc+Jzb3arYbVmoqMS4m6Oy43PX9GvQ7YpeDwPgs14IQJgxAD5jAPzFAPiMAfAXA+AzBsBfDIDPGAB/MQA+YwD8xQD4YCZlyaW0JSld37mWLsn0+Xl56UdX5cVXrupXqdMevn+lPPTZlTKyYZmsSEZkQGd71yRtGR4wriqZFYCCTnv//+WIXJ2vfR7lmbfT8reHLkgqo3+QPDeQiMifTKyXLXfUPg5x5TJbfnl1SaL+rAu2xKgAnJmpX/kdCME3/vHnWiKvff0Pbqtb+R0IwZZhc25AxgQA3Z53Z93dWp793nvsDnkM3Z4v/85aLTV2+1DJmO6QMQF4Q+/+1xrc/R1vvpOWv3mGrYCX/vTx2+TOzUvf/R0rtBW4y5BWwJgA/Oh8RIq2uwCkM0X5yp9zdshL//RXmyWZ6NNSY32WLZ/dwAB46uWfu/uf7/jaX78rMx8WtETtGr4lKt/8s9u15N6DtxX1Y+8zJgCvXYxIruiuBQCOA7zTTP8f+vtsuWcdWwBPNTMGgJOnr8uBgxe0RO3as3u93Hf3ci25wzFAB7zzIRa/Ilpy7/BzH8ixF+a0RK3a/sig7HrsVi25tyZZks23GFGtzAlAM9Oglb7xzM/kzDsZLVGztmxOyNcf/yUtNYfToB2AVeCTF5obCDsOH9WW4EW2BM3Y/rDe+Xc0d+d33Le+aMxqsDEBgGbHAZUwJvhnHRhzm8TSsN3h93TA20yfv5JJ/X8wKgBX50XOzLTWCgDWBw4/N8PZoTow27PrsWHX8/21bBkuykp3jz73BKMCAO20Ao5LH+blyPOXGYQbUPF3Prpa1tzS3rEvpt39wbgAYAs0NsW5XRVeCoJw7IXZ8lbqsHWN0NXBlubtjwy1XfEBq7/YBIet0SYxLgBw8Zol5654O8rCGOFVfQW5VUClv1f79ni12sevZ+OqkqxbYVxVMjMA0Mq6gBsYJyAMeL16OqWfMd+9dw+UKzxe7fTv6zFp3r+asQGAToWgEp4veFPXEaYvZOWn+t7rXSXc5T+l8/cj6+Nyp7432r/fLpMrPxgdAPjmkevy0P2rtNQd0+ezcu7CfDkUMzqGuDyb13d/Nt1hk9rqoZi+x8qVfeP6ZTKyIa5f6Y6XXrkiX9vpbVeq24wPAB6K/8KOYXn0YX//LTAMqBGISxqISxoIdKWmNSjVMtmFZ5hrwTO2ifjiFm1EKza6Lhv160n9Oiq8FwPXdjz/4qx89+gMH4r3GwIAmMprdw6bGkOwn/3e++UxEjAAPnMCALiDIgRun1yi5uBJOywkVrZgDIDPKgPgYGvgLdz1UfFrTREzAD6rFQDAbMjO7at9HxuYDBUfi4RHjl2uO/vFAPisXgAcCMKjutqJ3Y1sEdxBxcfu2ed1lbxexXcwAD5rFACHEwR0j9bo1CEthhksdHPcVHwHA+AztwGohMEyWgRsCQh7q4C7PbaA4I5fObh1iwHwWSsBqITtAWgVEIYwwSLWydMpfS1MZ7aKAfBZuwFwoIuEEOAxwI26mopV1SDB6vU5XcXG46G447vt4jTCAPgAzwd3+nRoBALrCVvu0EBoGFA2CebsUenPvJ0pl72q8IAWE1up0ZXk6dBdhOeC/TwdGq3DnTc2l6EMfgcDlRtwZ4c39f+BU/Yabgo8HdpHeBCmXuV3IAR+nA59MxA3KsfwULTmfh0MutGi1II7Ngal1cr7jGYXNtyhgkOnKvlSeDq0j9DtcXssCk+F8x66PW5Ph+OxKB3QzLPA6BbwdGhv8XRon/F0aH/xdGif8XRo/+DBG54O7TOeDu2fZvr/wNOhO6CZMQBghZOnQ3uDp0P3gFYegOfp0O3j6dA9oplp0Eo8Hbp1WNvg6dA9AqvAPB26e7BblqdD95hmxwGVMCbg6dCNYbsDT4fuUTwdurMw29Pus9Q8HbrD2mkFHNhbw9OhP4KKz9OhDYEt0NgU53ZVeCkIAk+H5unQRgUAeDp0a1Dp8dAPXq328evh6dBd1sq6gBsYJyAMePF0aHdMmvevZmwAoFMhqITnC3AQLk+Hrs3kyg9GBwC6EYJKPB36I6ZXfjA+ADA9Z8l717sXglowoEYgcLZOGE6HXru8JCODxledYAQAsFUCQfBidojqw2zP7beU5JaFJ0CNF5gAAKZIp3V2qN11AqoN8/wjOttj2lTnUgIVAAdbA2/hro/ujikb3JoRyAAANs+dv+r/2MBkqPio9BtW2sZsbmtWYAPgQBDeu65B0MUztgjuoOKv1UWttcuDW/EdgQ+AwwkCukfNPFoZJniUEXf8MFR8R2gCUAmDZYRhNsNWAXf7ocRCpQ/S4NatUAag0ocZncNPRWQ2G64gYBELFT8o05mtCn0AHOgioUXAMwfpvFV+BUkyZpdf2KuPih+WLk4jDEAdCATCgDWFlIYB7ybBnP2AVni8o9KzwtfGADQBgXAO53Xe/Q4GKjjgUFrAOyo8uaMByE3p24hQWxAOcIIxX9BXjdmmorYs9bpX6KL01bhTL9PZmWVRLShUcGAl94I9rQHIT4rIVn0Rhc0JBoDCTAOQzu8XS/boBVG42HLASmXy+7RH+qReEoWKLfKUlcnkx7VwXK+JQkVv/Ns0APaoLYWzek0UKpZEN2kIdFouk5vSyxEhCg17OpnoHy0HIJXJHbLE+pIWiULBFvs7A4n+iXIAMpnChC32QS0ShYLe8HcnEtFDNwLAcQCFC/r/iYQ1VQ4AcEGMQuREMhEbF3UzAOwGUVhYN7o/oix9ldm2PZjJFma1SBRYtsiVZDw6allW+Z8MuhkA4GwQBZ32csqzP3LDxwLAwTAFnTP4lRs+FgBgK0BBVX33h0UBYCtAQVV994dFAQC2AhQ0te7+UDMAmBFKZwtT+sVVeklkNLtq5qeS1vHa0tncXrGtp7VIZDbLfiIZ79+vpUXqBgBS6dwpTc1ntEhkJO3NvD6Q7B/TYk1LBgAD4pIUTukfWqWXREZB1yci0bHqgW8lrdtLS80Xdlgl+4gWiYxiR6ydA8uiR7VYV8MAAB+cJ+PYciCZjO3V0pJcBQA4NUqmqDflWYvrAOhgYhBbpjkopl6m9XTJQW811wEA/eYMAfUsrZ+vY5+/1s85vXSlqQCA/hCGgHqO1sumKz80HQDQH6Yrxfn9HBNQL2imz1+tpQA4ODtEvnM521NPWwEArBNIyT6k32iVXhJ1ha2LXBKxJhrN8zei9bZ95RVjO39U+1+f0UuijtIu+OsRK7ZjqRVetzwJgAMb6Gzb2qffdJVeEnkKd33LsvfV29jWCq2r3tJ0coBMnsNANxmP7dVexpxeesbzADjK3SLJ72MQqB2o+BGJ7fOiu1NLxwLgcIKgP2qH/jB2jaghW7s6+vFoJyu+Q+tkd6BrlM0Wd2iiJ4Qn0FFtJ7THcCge7zvqdVennq4FoBJaBZHieElK4/oLjOuvMSIUQva0LTIZkcikSN9kp+/2tWj9899CIAqjJZFxy5ZB/a3GpMwe1V9xRMhg9rT+HU4J2HLKtmQuIjIpEp3yo8JX+wXu6+WtD+vm6AAAAABJRU5ErkJggg==",
  "/icons/icon-512.png": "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",
  "/icons/icon-maskable-512.png": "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4AiM+T4lMZ52FwP0bNbU/5ExDT9d3KlPZ1CH/iUAACAhAQAACQkAAEhIAABAQgIAABISAACQkAAAgIQEAAAkJAAAICEBAAAJCQAASEgAAEBCAgAAEhIAAJCQAACAhAQAACQkAAAgIQEAAAkJAABISAAAQEICAAASEgAAkJAAAICEBAAAJCQAACAhAQAACQkAAEhIAABAQgIAABISAACQkAAAgIQEAAAkJAAAICEBAAAJCQAASEgAAEBCAgAAEhIAAJCQAACAhAQAACQkAAAgIQEAAAkJAABISAAAQEICAAASEgAAkJAAAICEBAAAJCQAACAhAQAACQkAAEhIAABAQgIAABISAACQkAAAgIQEAAAkJAAAICEBAAAJCQAASEgAAEBCAgAAEhIAAJCQAACAhAQAACQkAAAgIQEAAAkJAABISAAAQEICAAASEgAAkJAAAICEBAAAJCQAACAhAQAACQkAAEhIAABAQgIAABISAACQkAAAgIQEAAAkJAAAICEBAAAJCQAASEgAAEBCAgAAEhIAAJCQAACAhAQAACQkAAAgIQEAAAkJAABISAAAQEICAAASEgAAkJAAAICEBAAAJCQAACAhAQAACQkAAEhIAABAQgIAABISAACQkAAAgIQEAAAk9P8BmqbVSwZxJsYAAAAASUVORK5CYII="
};

// src/web-app.ts
var WEB_APP_MANIFEST_PATH = "/manifest.webmanifest";
var decodedIcons = new Map;
function iconBytes(path) {
  const base64 = WEB_APP_ICONS[path];
  if (base64 === undefined)
    return null;
  let bytes = decodedIcons.get(path);
  if (!bytes) {
    bytes = Uint8Array.from(atob(base64), (char) => char.charCodeAt(0)).buffer;
    decodedIcons.set(path, bytes);
  }
  return bytes;
}
function webAppAssetResponse(request, pathname) {
  if (request.method !== "GET" && request.method !== "HEAD")
    return null;
  if (pathname === WEB_APP_MANIFEST_PATH) {
    return new Response(request.method === "HEAD" ? null : manifest_default, {
      headers: {
        "content-type": "application/manifest+json; charset=utf-8",
        "cache-control": "no-cache"
      }
    });
  }
  const bytes = iconBytes(pathname);
  if (!bytes)
    return null;
  return new Response(request.method === "HEAD" ? null : bytes, {
    headers: {
      "content-type": "image/png",
      "cache-control": "public, max-age=86400"
    }
  });
}

// src/worker.ts
var OBJECT_PREFIX = "/o/";
var INTERFACE_BINDING_PREFIX = "interface-bindings/";
var MAX_CURSOR_LENGTH3 = 4096;
var ICON_PATH = "/icons/takos-storage.svg";
function json2(body, status = 200) {
  return new Response(JSON.stringify(body), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "x-content-type-options": "nosniff"
    }
  });
}
function html(body) {
  return new Response(body, {
    headers: {
      "content-type": "text/html; charset=utf-8",
      "cache-control": "no-store",
      "x-content-type-options": "nosniff",
      "x-frame-options": "DENY",
      "referrer-policy": "no-referrer"
    }
  });
}
function svgAsset(body) {
  return new Response(body, {
    headers: {
      "content-type": "image/svg+xml; charset=utf-8",
      "cache-control": "public, max-age=86400",
      "x-content-type-options": "nosniff"
    }
  });
}
var OBJECT_PERMISSION_BY_METHOD = {
  GET: "storage.object.read",
  HEAD: "storage.object.read",
  PUT: "storage.object.write",
  DELETE: "storage.object.delete"
};
function interfaceResourceUri(env, path, requestUrl) {
  const base = env.APP_URL?.trim() || requestUrl;
  if (!base)
    return "";
  try {
    const origin = new URL(base);
    if (origin.protocol !== "https:" || origin.username || origin.password) {
      return "";
    }
    return new URL(path, origin.origin).href;
  } catch {
    return "";
  }
}
function bindingStoragePrefix(interfaceBindingId) {
  return `${INTERFACE_BINDING_PREFIX}${encodeURIComponent(interfaceBindingId)}/`;
}
function validRelativeKey(storagePrefix, value) {
  return value.length > 0 && physicalObjectKeyFits(storagePrefix, value) && !value.startsWith("/") && !value.includes("\x00");
}
function validRelativePrefix(storagePrefix, value) {
  return physicalObjectKeyFits(storagePrefix, value) && !value.startsWith("/") && !value.includes("\x00");
}
async function fetchHandler(request, env, interfaceUserInfoFetch) {
  const url = new URL(request.url);
  if (request.method === "GET" && url.pathname === "/healthz") {
    return json2({ status: "ok", service: "takos-storage" });
  }
  if (request.method === "GET" && url.pathname === ICON_PATH) {
    return svgAsset(takos_storage_default);
  }
  const webAppAsset = webAppAssetResponse(request, url.pathname);
  if (webAppAsset)
    return webAppAsset;
  if (request.method === "GET" && (url.pathname === "/" || url.pathname === "/ui")) {
    return html(storageConsoleHtml());
  }
  const mcpResponse = await handleMcpRoute(request, env, interfaceUserInfoFetch);
  if (mcpResponse)
    return mcpResponse;
  const authResponse = await handleAuthRoute(request, env);
  if (authResponse)
    return authResponse;
  const driveResponse = await handleDriveRoute(request, env);
  if (driveResponse)
    return driveResponse;
  const isListPath = url.pathname === "/o" || url.pathname === "/o/";
  const isObjectPath = url.pathname.startsWith(OBJECT_PREFIX) && !isListPath;
  if (!isListPath && !isObjectPath)
    return json2({ error: "not_found" }, 404);
  const expectedPermission = isListPath ? request.method === "GET" ? "storage.object.list" : null : OBJECT_PERMISSION_BY_METHOD[request.method] ?? null;
  if (!expectedPermission)
    return json2({ error: "method_not_allowed" }, 405);
  const audience = interfaceResourceUri(env, "/o", request.url);
  if (!hasValidInterfaceOAuthConfiguration({
    issuerUrl: env.OIDC_ISSUER_URL,
    audience,
    workspaceId: env.APP_WORKSPACE_ID,
    capsuleId: env.APP_CAPSULE_ID
  })) {
    return json2({ error: "interface_oauth_unconfigured" }, 503);
  }
  const bearer = /^Bearer\s+(.+)$/i.exec(request.headers.get("authorization") ?? "");
  if (!bearer)
    return json2({ error: "missing_bearer_token" }, 401);
  const authorization = await authorizeInterfaceOAuthBearer(request, bearer[1], expectedPermission, {
    issuerUrl: env.OIDC_ISSUER_URL,
    expectedAudience: audience,
    expectedWorkspaceId: env.APP_WORKSPACE_ID,
    expectedCapsuleId: env.APP_CAPSULE_ID,
    allowAppShared: true,
    ...interfaceUserInfoFetch ? { fetchImpl: interfaceUserInfoFetch } : {}
  });
  if (!authorization) {
    return json2({ error: "invalid_interface_oauth_token" }, 401);
  }
  const storagePrefix = authorization.appSharedNamespace ? `interface-app-data/${authorization.appSharedNamespace}/` : bindingStoragePrefix(authorization.interfaceBindingId);
  if (isListPath) {
    const requested = url.searchParams.get("prefix") ?? "";
    if (!validRelativePrefix(storagePrefix, requested)) {
      return json2({ error: "invalid_prefix" }, 400);
    }
    const cursor = url.searchParams.get("cursor");
    if (cursor !== null && (cursor.length === 0 || cursor.length > MAX_CURSOR_LENGTH3)) {
      return json2({ error: "invalid_cursor" }, 400);
    }
    const listing = await env.BUCKET.list({
      prefix: `${storagePrefix}${requested}`,
      limit: 1000,
      include: ["customMetadata"],
      ...cursor ? { cursor } : {}
    });
    return json2({
      objects: listing.objects.filter((object) => !isDriveDeletionTombstone(object)).map((object) => ({
        key: object.key.slice(storagePrefix.length),
        size: object.size,
        uploaded: object.uploaded
      })),
      truncated: listing.truncated,
      ...listing.truncated && listing.cursor ? { cursor: listing.cursor } : {}
    });
  }
  let key;
  try {
    key = decodeURIComponent(url.pathname.slice(OBJECT_PREFIX.length));
  } catch {
    return json2({ error: "invalid_key" }, 400);
  }
  if (!validRelativeKey(storagePrefix, key))
    return json2({ error: "invalid_key" }, 400);
  const physicalKey = `${storagePrefix}${key}`;
  if (expectedPermission === "storage.object.read") {
    let object;
    let body = null;
    if (request.method === "HEAD") {
      object = await env.BUCKET.head(physicalKey);
    } else {
      object = await env.BUCKET.get(physicalKey);
      body = object?.body ?? null;
    }
    if (!object || isDriveDeletionTombstone(object))
      return json2({ error: "not_found" }, 404);
    const headers = new Headers({
      "content-type": storedContentType(object.httpMetadata?.contentType),
      "content-disposition": "attachment",
      "content-security-policy": "default-src 'none'; sandbox",
      "x-content-type-options": "nosniff",
      "referrer-policy": "no-referrer"
    });
    if (object.httpEtag)
      headers.set("etag", object.httpEtag);
    return new Response(body, { status: 200, headers });
  }
  if (expectedPermission === "storage.object.write") {
    const precondition = writePrecondition(request, {
      createOnlyByDefault: true
    });
    if ("response" in precondition)
      return precondition.response;
    const contentType = storedContentType(request.headers.get("content-type"));
    const body = await boundedRequestBody(request, undefined, env.BUCKET.acceptsUnknownLength);
    if (!body.ok)
      return json2({ error: body.error }, body.status);
    try {
      const object = await env.BUCKET.put(physicalKey, body.body, {
        httpMetadata: { contentType },
        onlyIf: precondition.onlyIf
      });
      if (!object)
        return json2({ error: "precondition_failed" }, 412);
      return json2({ ok: true, key }, 201);
    } catch (error) {
      if (error instanceof RequestBodyTooLargeError) {
        return json2({ error: "object_too_large" }, 413);
      }
      throw error;
    } finally {
      await body.dispose();
    }
  }
  if (!request.headers.has("if-match"))
    return json2({ error: "if_match_required" }, 428);
  const etag = exactContentEtag(request.headers.get("if-match"));
  if (etag === null)
    return json2({ error: "invalid_if_match" }, 400);
  try {
    await deleteStoredObject(env.BUCKET, physicalKey, etag);
  } catch (error) {
    if (error instanceof DriveOperationError && error.code === "revision_conflict") {
      return json2({ error: "precondition_failed" }, 412);
    }
    throw error;
  }
  return json2({ ok: true, key });
}
function createStorageWorker(interfaceUserInfoFetch) {
  return {
    fetch: (request, env) => fetchHandler(request, env, interfaceUserInfoFetch)
  };
}
var worker_default = createStorageWorker();

// src/object-bucket-adapter.ts
var MAGIC = new TextEncoder().encode(`takos-storage.object-envelope.v2
`);
var MAX_HEADER = 16 * 1024;
var PREFIX = MAGIC.length + 4;
var MAX_SCANNED_PER_PAGE = 128;

class ObjectBucketFormatError extends Error {
  constructor() {
    super("object is not a Storage ObjectBucket envelope");
    this.name = "ObjectBucketFormatError";
  }
}
async function httpEtag(etag) {
  if (!etag)
    throw new ObjectBucketFormatError;
  const digest = new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(etag)));
  return `"ob1-${Array.from(digest, (byte) => byte.toString(16).padStart(2, "0")).join("")}"`;
}
function validateMetadata(value) {
  if (!value || typeof value !== "object" || Array.isArray(value))
    throw new ObjectBucketFormatError;
  const input = value;
  if (input.v !== 2 || typeof input.nonce !== "string" || !/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/iu.test(input.nonce) || input.kind !== "live" && input.kind !== "finalized") {
    throw new ObjectBucketFormatError;
  }
  if (input.kind === "finalized") {
    if (Object.keys(input).some((key) => !["v", "kind", "nonce"].includes(key)))
      throw new ObjectBucketFormatError;
    return { v: 2, kind: "finalized", nonce: input.nonce };
  }
  if (typeof input.uploadedAtMillis !== "number" || !Number.isSafeInteger(input.uploadedAtMillis) || input.uploadedAtMillis < 0 || Object.keys(input).some((key) => ![
    "v",
    "kind",
    "nonce",
    "uploadedAtMillis",
    "contentType",
    "customMetadata"
  ].includes(key)))
    throw new ObjectBucketFormatError;
  const contentType = input.contentType;
  const custom = input.customMetadata;
  if (contentType !== undefined && (typeof contentType !== "string" || !contentType.length || contentType.length > 256) || custom !== undefined && (!custom || typeof custom !== "object" || Array.isArray(custom) || Object.entries(custom).some(([key, item]) => !key.length || key.length > 256 || typeof item !== "string" || item.length > 4096)))
    throw new ObjectBucketFormatError;
  return {
    v: 2,
    kind: "live",
    nonce: input.nonce,
    uploadedAtMillis: input.uploadedAtMillis,
    ...contentType === undefined ? {} : { contentType },
    ...custom === undefined ? {} : { customMetadata: custom }
  };
}
function envelope(metadata) {
  const json = new TextEncoder().encode(JSON.stringify(metadata));
  if (json.length > MAX_HEADER)
    throw new TypeError("Storage metadata exceeds envelope limit");
  const result = new Uint8Array(PREFIX + json.length);
  result.set(MAGIC);
  new DataView(result.buffer).setUint32(MAGIC.length, json.length, false);
  result.set(json, PREFIX);
  return result;
}
function encodeMetadata(options) {
  let metadata;
  try {
    metadata = validateMetadata({
      v: 2,
      kind: "live",
      nonce: crypto.randomUUID(),
      uploadedAtMillis: Date.now(),
      ...options?.httpMetadata?.contentType === undefined ? {} : { contentType: options.httpMetadata.contentType },
      ...options?.customMetadata === undefined ? {} : { customMetadata: options.customMetadata }
    });
  } catch {
    throw new TypeError("invalid Storage object metadata");
  }
  return envelope(metadata);
}
function finalizedEnvelope() {
  return envelope({ v: 2, kind: "finalized", nonce: crypto.randomUUID() });
}
function byteStream(bytes) {
  return new ReadableStream({
    start(controller) {
      if (bytes.length)
        controller.enqueue(bytes);
      controller.close();
    }
  });
}
async function sizedInput(input) {
  if (!(input instanceof ReadableStream)) {
    const bytes = typeof input === "string" ? new TextEncoder().encode(input) : new Uint8Array(input);
    return { stream: byteStream(bytes), size: bytes.byteLength };
  }
  const known = streamLengths.get(input);
  if (known !== undefined)
    return { stream: input, size: known };
  const pages = [];
  const pageSize = 64 * 1024;
  let size = 0;
  const reader = input.getReader();
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done)
        break;
      if (!(value instanceof Uint8Array))
        throw new TypeError("invalid chunk");
      if (size + value.length > MAX_STORED_OBJECT_BYTES)
        throw new RequestBodyTooLargeError;
      for (let start = 0;start < value.length; ) {
        const offset = size % pageSize;
        if (!offset)
          pages.push(new Uint8Array(pageSize));
        const count = Math.min(pageSize - offset, value.length - start);
        pages[pages.length - 1].set(value.subarray(start, start + count), offset);
        start += count;
        size += count;
      }
    }
  } catch (error) {
    await reader.cancel().catch(() => {
      return;
    });
    throw error;
  } finally {
    reader.releaseLock();
  }
  let index = 0;
  return {
    size,
    stream: new ReadableStream({
      pull(controller) {
        if (index >= pages.length)
          return controller.close();
        const remaining = size - index * pageSize;
        controller.enqueue(pages[index++].subarray(0, remaining));
      }
    })
  };
}
function prepend(header, input, remaining) {
  const reader = input.getReader();
  let first = true;
  return new ReadableStream({
    async pull(controller) {
      if (first) {
        first = false;
        controller.enqueue(header);
        return;
      }
      const { done, value } = await reader.read();
      if (done) {
        if (remaining !== 0)
          throw new ObjectBucketFormatError;
        controller.close();
        return;
      }
      remaining -= value.byteLength;
      if (remaining < 0) {
        await reader.cancel().catch(() => {
          return;
        });
        throw new ObjectBucketFormatError;
      }
      controller.enqueue(value);
    },
    cancel(reason) {
      return reader.cancel(reason);
    }
  }, { highWaterMark: 0 });
}
async function decode(input, physicalSize) {
  const reader = input.getReader();
  let buffered = new Uint8Array(PREFIX);
  let received = 0;
  let carry = new Uint8Array(0);
  try {
    if (!Number.isSafeInteger(physicalSize) || physicalSize < PREFIX)
      throw new ObjectBucketFormatError;
    while (received < buffered.length) {
      if (!carry.length) {
        const { done, value } = await reader.read();
        if (done || !(value instanceof Uint8Array))
          throw new ObjectBucketFormatError;
        carry = value;
      }
      const take = Math.min(buffered.length - received, carry.length);
      buffered.set(carry.subarray(0, take), received);
      received += take;
      carry = carry.subarray(take);
      if (received === PREFIX && buffered.length === PREFIX) {
        if (MAGIC.some((byte, index) => buffered[index] !== byte))
          throw new ObjectBucketFormatError;
        const length = new DataView(buffered.buffer).getUint32(MAGIC.length, false);
        if (!length || length > MAX_HEADER || PREFIX + length > physicalSize)
          throw new ObjectBucketFormatError;
        buffered = new Uint8Array(PREFIX + length);
      }
    }
    const needed = buffered.length;
    let metadata;
    try {
      metadata = validateMetadata(JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(buffered.subarray(PREFIX))));
    } catch {
      throw new ObjectBucketFormatError;
    }
    if (metadata.kind === "finalized" && physicalSize !== needed)
      throw new ObjectBucketFormatError;
    const first = carry;
    let pending = first.length > 0;
    return {
      metadata,
      size: physicalSize - needed,
      body: new ReadableStream({
        async pull(controller) {
          if (pending) {
            pending = false;
            controller.enqueue(first);
            return;
          }
          const { done, value } = await reader.read();
          if (done)
            controller.close();
          else
            controller.enqueue(value);
        },
        cancel(reason) {
          return reader.cancel(reason);
        }
      }, { highWaterMark: 0 })
    };
  } catch (error) {
    await reader.cancel().catch(() => {
      return;
    });
    throw error;
  }
}
async function r2Object(key, etag, metadata, size) {
  return {
    key,
    size,
    uploaded: new Date(metadata.uploadedAtMillis),
    httpEtag: await httpEtag(etag),
    httpMetadata: {
      contentType: metadata.contentType ?? "application/octet-stream"
    },
    customMetadata: metadata.customMetadata ?? {}
  };
}
function condition(options) {
  const onlyIf = options?.onlyIf;
  if (!onlyIf)
    throw new TypeError("Storage ObjectBucket writes require a condition");
  const match = onlyIf instanceof Headers ? onlyIf.get("if-match") ?? undefined : onlyIf.etagMatches;
  const none = onlyIf instanceof Headers ? onlyIf.get("if-none-match") ?? undefined : onlyIf.etagDoesNotMatch;
  if (match && none)
    throw new TypeError("conflicting object conditions");
  if (match) {
    return { ifMatch: match };
  }
  if (none === "*")
    return { ifNoneMatch: "*" };
  if (none)
    throw new TypeError("unsupported object condition");
  throw new TypeError("Storage ObjectBucket writes require a condition");
}
function isPrecondition(error) {
  return error instanceof Error && error.name === "precondition_failed";
}
function createObjectBucketAdapter(binding) {
  const markers = new Map;
  async function read(key, options = {}) {
    const raw = options.body ? await binding.get(key) : await binding.get(key, {
      range: { offset: 0, length: PREFIX + MAX_HEADER },
      ...options.ifMatch === undefined ? {} : { ifMatch: options.ifMatch }
    });
    if (!raw)
      return null;
    return { raw, decoded: await decode(raw.body, raw.size) };
  }
  return {
    acceptsUnknownLength: true,
    async head(key) {
      const item = await read(key);
      if (!item)
        return null;
      await item.decoded.body.cancel();
      if (item.decoded.metadata.kind === "finalized")
        return null;
      return r2Object(key, item.raw.etag, item.decoded.metadata, item.decoded.size);
    },
    async get(key) {
      const item = await read(key, { body: true });
      if (!item)
        return null;
      const { body, metadata, size } = item.decoded;
      if (metadata.kind === "finalized") {
        await body.cancel();
        return null;
      }
      streamLengths.set(body, size);
      return {
        ...await r2Object(key, item.raw.etag, metadata, size),
        body,
        arrayBuffer: () => new Response(body).arrayBuffer()
      };
    },
    async put(key, value, options) {
      const header = encodeMetadata(options);
      const requested = condition(options);
      let onlyIf = requested;
      if (requested.ifMatch) {
        const current = await read(key);
        if (!current)
          return null;
        await current.decoded.body.cancel();
        if (current.decoded.metadata.kind === "finalized")
          return null;
        if (await httpEtag(current.raw.etag) !== requested.ifMatch)
          return null;
        onlyIf = { ifMatch: current.raw.etag };
      } else if (requested.ifNoneMatch) {
        const current = await read(key);
        if (current) {
          await current.decoded.body.cancel();
          if (current.decoded.metadata.kind !== "finalized")
            return null;
          onlyIf = { ifMatch: current.raw.etag };
        }
      }
      try {
        const metadata = validateMetadata(JSON.parse(new TextDecoder().decode(header.slice(PREFIX))));
        if (metadata.kind !== "live")
          throw new ObjectBucketFormatError;
        const { stream, size } = await sizedInput(value);
        const contentLength = header.byteLength + size;
        const payload = prepend(header, stream, size);
        const result = await binding.put(key, payload, { ...onlyIf, contentLength }).finally(async () => {
          if (!payload.locked)
            await payload.cancel().catch(() => {
              return;
            });
        });
        if (result.size !== contentLength)
          throw new ObjectBucketFormatError;
        if (metadata.customMetadata?.["takos-storage-deleting"] === "1") {
          markers.set(key, result.etag);
        } else {
          markers.delete(key);
        }
        return r2Object(key, result.etag, metadata, size);
      } catch (error) {
        if (isPrecondition(error))
          return null;
        throw error;
      }
    },
    async delete(keys) {
      const selected = typeof keys === "string" ? [keys] : keys;
      for (const key of selected) {
        const marker = markers.get(key);
        if (!marker)
          throw new ObjectBucketFormatError;
        markers.delete(key);
        try {
          const finalized = finalizedEnvelope();
          const contentLength = finalized.byteLength;
          const receipt = await binding.put(key, byteStream(finalized), {
            contentLength,
            ifMatch: marker
          });
          if (receipt.size !== contentLength)
            throw new ObjectBucketFormatError;
        } catch (error) {
          if (isPrecondition(error))
            throw new Error("Storage deletion finalization conflict", {
              cause: error
            });
          throw error;
        }
      }
    },
    async list(options = {}) {
      const limit = options.limit ?? 1000;
      const objects = [];
      let budget = MAX_SCANNED_PER_PAGE;
      let cursor = options.cursor;
      const cursors = new Set;
      while (true) {
        const page = await binding.list({
          ...options.prefix === undefined ? {} : { prefix: options.prefix },
          ...cursor === undefined ? {} : { cursor },
          limit: Math.min(limit - objects.length, budget)
        });
        budget -= Math.max(1, page.objects.length);
        for (const listed of page.objects) {
          let item;
          try {
            item = await read(listed.key, { ifMatch: listed.etag });
          } catch (error) {
            if (isPrecondition(error))
              throw new Error("object changed during Storage listing", {
                cause: error
              });
            throw error;
          }
          if (!item || item.raw.etag !== listed.etag) {
            if (item)
              await item.decoded.body.cancel();
            throw new Error("object changed during Storage listing");
          }
          await item.decoded.body.cancel();
          if (item.decoded.metadata.kind === "finalized")
            continue;
          objects.push(await r2Object(listed.key, listed.etag, item.decoded.metadata, item.decoded.size));
        }
        if (!page.truncated)
          return { objects, truncated: false };
        if (!page.cursor || page.cursor === cursor || cursors.has(page.cursor)) {
          throw new Error("invalid Storage listing cursor");
        }
        if (objects.length >= limit || budget <= 0)
          return { objects, truncated: true, cursor: page.cursor };
        cursors.add(page.cursor);
        cursor = page.cursor;
      }
    }
  };
}

// src/worker-object-bucket.ts
function endpointOrigin(request, env) {
  if (env.APP_ORIGIN_SOURCE !== "worker_endpoint" || env.APP_URL !== undefined || env.OIDC_REDIRECT_URI !== undefined || env.OIDC_CLIENT_SECRET !== undefined || !env.APP_CAPSULE_ID?.trim() || !env.OIDC_OWNER_SUB?.trim())
    return;
  const url = new URL(request.url);
  if (url.protocol !== "https:" || url.username || url.password || url.port)
    return;
  return url.origin;
}
function createObjectBucketWorker() {
  return {
    fetch(request, env) {
      const origin = endpointOrigin(request, env);
      return worker_default.fetch(request, {
        ...env,
        ...origin ? { APP_URL: origin } : {},
        BUCKET: createObjectBucketAdapter(env.BUCKET)
      });
    }
  };
}
var worker_object_bucket_default = createObjectBucketWorker();
export {
  createObjectBucketWorker,
  worker_object_bucket_default as default
};

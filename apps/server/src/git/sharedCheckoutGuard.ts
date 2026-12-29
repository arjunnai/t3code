import type { ProjectId } from "@t3tools/contracts/baseSchemas";
import { GitCommandError } from "@t3tools/contracts/git";
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts/orchestrationV2";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { isNetworkPath, workspaceRelativeFilePath } from "@t3tools/shared/path";
import * as Cache from "effect/Cache";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Semaphore from "effect/Semaphore";

import * as ServerConfig from "../config.ts";
import { isWithinRoot } from "../workspace/KnownWorkspaces.ts";
import * as GitWorkflowService from "./GitWorkflowService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";
import { projectFolders } from "../workspace/WorkspaceFolders.ts";

type CheckoutThread = Pick<
  OrchestrationV2ThreadShell,
  "id" | "title" | "projectId" | "worktreePath" | "activityRunStatus"
>;

const samePath = (left: string, right: string) => workspaceRelativeFilePath(left, right) === ".";

const isStrictlyInside = (candidate: string, parent: string) => {
  const relative = workspaceRelativeFilePath(candidate, parent);
  return relative !== null && relative !== ".";
};

// A plain descendant inherits both Git discovery and the workspace's VCS config.
// Recheck every turn: a clone, submodule init or change to a symlink can change the lease.
export const makeSharedCheckoutRoots = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const gitWorkflow = yield* GitWorkflowService.GitWorkflowService;
  const { baseDir } = yield* ServerConfig.ServerConfig;
  const environment = yield* HostProcess.Environment;
  const probe = (cwd: string) =>
    gitWorkflow.repositoryRoot(cwd).pipe(Effect.orElseSucceed(() => null));

  return Effect.fn("ProviderTurnStartService.sharedCheckoutRoots")(function* (
    project: Parameters<typeof projectFolders>[0],
    policyPaths: ReadonlyArray<string>,
  ) {
    const folders = yield* projectFolders(project).pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provideService(Path.Path, path),
    );
    const paths = new Set([
      project.workspaceRoot,
      ...folders.map((folder) => folder.path),
      ...policyPaths,
    ]);
    const workspace = path.resolve(project.workspaceRoot);
    if (paths.size === 1) return { paths, roots: [(yield* probe(workspace)) ?? workspace] };

    // Start the workspace probe first, but let independent checkouts probe in parallel.
    const checkoutRoot = yield* Effect.cached(probe(workspace));
    const device = yield* Effect.gen(function* () {
      if (environment.GIT_CEILING_DIRECTORIES || isNetworkPath(workspace)) return null;
      const real = yield* fileSystem.realPath(workspace);
      const ceiling = yield* fileSystem.realPath(baseDir);
      if (real !== workspace || isWithinRoot(path, ceiling, real)) return null;
      return (yield* fileSystem.stat(real)).dev;
    }).pipe(Effect.orElseSucceed(() => null));

    // Shared ancestors need one check per batch. HEAD also catches bare repositories
    // and Git's metadata directories, where Git does not report an enclosing work tree.
    const plainFolders = yield* Cache.make({
      capacity: 256,
      lookup: Effect.fnUntraced(
        function* (folder: string) {
          const info = yield* fileSystem.lstat(folder);
          if (info.type !== "Directory" || info.dev !== device) return false;
          for (const marker of [".git", "HEAD", ".jj", ".sl", ".hg", ".t3code"]) {
            const missing = yield* fileSystem.lstat(path.join(folder, marker)).pipe(
              Effect.match({
                onFailure: (error) => error.reason._tag === "NotFound",
                onSuccess: () => false,
              }),
            );
            if (!missing) return false;
          }
          return true;
        },
        Effect.orElseSucceed(() => false),
      ),
    });
    const inheritsCheckout = Effect.fnUntraced(function* (cwd: string) {
      if (device === null || !cwd.startsWith(workspace + path.sep)) return false;
      let folder = workspace;
      for (const part of cwd.slice(workspace.length + 1).split(path.sep)) {
        folder = path.join(folder, part);
        if (!(yield* Cache.get(plainFolders, folder))) return false;
      }
      return true;
    });

    const roots = yield* Effect.forEach(
      paths,
      Effect.fnUntraced(function* (folder) {
        const cwd = path.resolve(folder);
        if (cwd === workspace) return (yield* checkoutRoot) ?? cwd;
        if (yield* inheritsCheckout(cwd)) {
          const root = yield* checkoutRoot;
          if (root !== null && isWithinRoot(path, workspace, root)) return root;
        }
        return (yield* probe(cwd)) ?? cwd;
      }),
      { concurrency: 8 },
    );
    return { paths, roots };
  });
});

/** Threads with an active run whose working directory is one of `checkoutPaths`. */
export function busyThreadsInCheckout<T extends CheckoutThread>(input: {
  readonly checkoutPaths: ReadonlyArray<string>;
  readonly projectIds: ReadonlySet<ProjectId>;
  readonly threads: ReadonlyArray<T>;
}): ReadonlyArray<T> {
  return input.threads.filter((thread) => {
    if ((thread.activityRunStatus ?? null) === null) return false;
    const { worktreePath } = thread;
    return worktreePath === null
      ? input.projectIds.has(thread.projectId)
      : input.checkoutPaths.some((checkoutPath) => samePath(worktreePath, checkoutPath));
  });
}

function describeBusyCheckout(titles: ReadonlyArray<string>): string {
  const quoted = titles.map((title) => `'${title}'`);
  const names =
    quoted.length <= 2
      ? quoted.join(" and ")
      : `${quoted.slice(0, 2).join(", ")} and ${quoted.length - 2} more`;
  return `${names} ${quoted.length === 1 ? "is" : "are"} still working in this checkout. Wait for ${quoted.length === 1 ? "it" : "them"} to finish, or use a worktree for a separate branch.`;
}

// Every realPath call shares Node's 4 libuv workers; cap probes so guards never starve other I/O.
const realPathPermits = Semaphore.makeUnsafe(2);
const PROJECT_PROBE_CONCURRENCY = 4;

/** Switching a shared checkout's ref moves every thread working in it, mid-turn included. */
export const assertCheckoutIdle = Effect.fn("sharedCheckoutGuard.assertCheckoutIdle")(function* (
  operation: string,
  cwd: string,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const gitWorkflow = yield* GitWorkflowService.GitWorkflowService;
  const projectService = yield* ProjectService.ProjectService;
  const threadManagement = yield* ThreadManagementService.ThreadManagementService;
  const taskFolders = yield* TaskFolders.TaskFolders;
  // Archiving does not stop a run, so archived threads can still be working. Fails open.
  const activeSnapshot = yield* threadManagement
    .getShellSnapshot({ activityCandidatesOnly: true })
    .pipe(Effect.orElseSucceed(() => ({ threads: [], archivedThreads: [] })));
  const activeThreads = [...activeSnapshot.threads, ...activeSnapshot.archivedThreads].filter(
    (thread) => (thread.activityRunStatus ?? null) !== null,
  );
  if (activeThreads.length === 0) return;
  // Touching a network path from Windows signs in to its host, so those stay as written.
  const realPath = (target: string) =>
    isNetworkPath(target)
      ? Effect.succeed(target)
      : realPathPermits
          .withPermits(1)(fileSystem.realPath(target))
          .pipe(Effect.orElseSucceed(() => target));
  const realPaths = (targets: ReadonlyArray<string>) =>
    Effect.forEach(targets, realPath, { concurrency: PROJECT_PROBE_CONCURRENCY });
  // `git checkout` from a subdirectory moves the whole checkout; records may hold either spelling.
  const root = yield* gitWorkflow.repositoryRoot(cwd).pipe(Effect.orElseSucceed(() => null));
  const rootPaths = root === null ? [] : [...new Set([root, yield* realPath(root)])];
  const checkoutPaths = [...new Set([cwd, yield* realPath(cwd), ...rootPaths])];
  // A thread in a task folder records its project folder, which sits beside or above each checkout.
  const taskProjectPaths = yield* Effect.forEach(
    checkoutPaths,
    (checkoutPath) =>
      taskFolders.find(checkoutPath).pipe(
        Effect.map((taskFolder) => (taskFolder === null ? [] : [taskFolder.projectPath])),
        Effect.orElseSucceed(() => []),
      ),
    { concurrency: "unbounded" },
  );
  const uniqueTaskProjectPaths = [...new Set(taskProjectPaths.flat())];
  const threadPaths = [
    ...new Set([
      ...checkoutPaths,
      ...uniqueTaskProjectPaths,
      ...(yield* realPaths(uniqueTaskProjectPaths)),
    ]),
  ];
  const matchesCheckout = (folderPath: string) =>
    checkoutPaths.some((checkoutPath) => samePath(folderPath, checkoutPath));
  const matchesRoot = (folderPath: string) =>
    rootPaths.some((rootPath) => samePath(folderPath, rootPath));
  const matchesThreadPath = (folderPath: string) =>
    threadPaths.some((threadPath) => samePath(folderPath, threadPath));
  const isInsideRoot = (folderPath: string) =>
    rootPaths.some((rootPath) => isStrictlyInside(folderPath, rootPath));
  const isInsideSameRepository = Effect.fnUntraced(function* (folderPath: string) {
    if (root === null || !isInsideRoot(folderPath)) return false;
    const folderRoot = yield* gitWorkflow
      .repositoryRoot(folderPath)
      .pipe(Effect.orElseSucceed(() => null));
    if (folderRoot === null) return false;
    return matchesRoot(folderRoot) || matchesRoot(yield* realPath(folderRoot));
  });
  const worktreePathsToCheck = [
    ...new Set(
      activeThreads.flatMap((thread) =>
        thread.worktreePath === null || matchesThreadPath(thread.worktreePath)
          ? []
          : [thread.worktreePath],
      ),
    ),
  ];
  const matchedWorktreePaths = yield* Effect.forEach(
    worktreePathsToCheck,
    Effect.fnUntraced(function* (worktreePath) {
      const resolved = yield* realPath(worktreePath);
      if (matchesThreadPath(resolved)) return [worktreePath];
      return (yield* isInsideSameRepository(resolved)) ? [worktreePath] : [];
    }),
    { concurrency: PROJECT_PROBE_CONCURRENCY },
  );
  // Only projects with a running local thread can make the checkout busy, so idle projects on
  // slow volumes are never probed on disk.
  const activeLocalProjectIds = new Set(
    activeThreads
      .filter((thread) => thread.worktreePath === null)
      .map(({ projectId }) => projectId),
  );
  const candidateProjects =
    activeLocalProjectIds.size === 0
      ? []
      : (yield* projectService.snapshot.pipe(
          Effect.map((snapshot) => snapshot.projects),
          Effect.orElseSucceed(() => []),
        )).filter((project) => activeLocalProjectIds.has(project.id));
  const matchedProjectIds = yield* Effect.forEach(
    candidateProjects,
    // Untraced: runs once per candidate project inside assertCheckoutIdle's span.
    Effect.fnUntraced(function* ({ id, workspaceRoot, trackedFolders = [] }) {
      const paths = [workspaceRoot, ...trackedFolders.map(({ path }) => path)];
      if (paths.some(matchesCheckout)) return [id];
      const resolvedPaths = yield* realPaths(paths);
      if (resolvedPaths.some(matchesCheckout)) return [id];
      if (root === null) return [];
      const workspaceRoots = [workspaceRoot, resolvedPaths[0] ?? workspaceRoot];
      if (rootPaths.some((rootPath) => workspaceRoots.some((w) => isStrictlyInside(rootPath, w)))) {
        // Snapshot trackedFolders sync asynchronously; check disk for freshly cloned child repos.
        const liveFolders = (yield* projectFolders({ workspaceRoot, trackedFolders })).map(
          ({ path }) => path,
        );
        if (liveFolders.some(matchesCheckout)) return [id];
        if ((yield* realPaths(liveFolders)).some(matchesCheckout)) return [id];
      }
      // A project folder inside the checkout shares it unless it is its own nested repository.
      for (const folderPath of new Set(resolvedPaths)) {
        if (yield* isInsideSameRepository(folderPath)) return [id];
      }
      return [];
    }),
    { concurrency: PROJECT_PROBE_CONCURRENCY },
  );
  const busy = busyThreadsInCheckout({
    checkoutPaths: [...threadPaths, ...matchedWorktreePaths.flat()],
    projectIds: new Set(matchedProjectIds.flat()),
    threads: activeThreads,
  });
  const titles = [...new Map(busy.map((thread) => [thread.id, thread.title])).values()];
  if (titles.length === 0) return;
  return yield* new GitCommandError({
    operation,
    command: "git checkout",
    cwd,
    detail: describeBusyCheckout(titles),
  });
});

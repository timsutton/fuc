use std::{
    borrow::Cow,
    ffi::OsStr,
    fmt::Debug,
    fs, io,
    marker::PhantomData,
    path::{MAIN_SEPARATOR_STR, Path},
};

use bon::Builder;

use crate::{
    Error,
    ops::{IoErr, compat::DirectoryOp},
};

/// Removes a file or directory at this path, after removing all its contents.
///
/// This function does **not** follow symbolic links: it will simply remove
/// the symbolic link itself.
///
/// # Errors
///
/// Returns the underlying I/O errors that occurred.
pub fn remove_file<P: AsRef<Path>>(path: P) -> Result<(), Error> {
    RemoveOp::builder()
        .files([Cow::Borrowed(path.as_ref())])
        .build()
        .run()
}

#[derive(Debug, Builder)]
pub struct RemoveOp<'a, I: Into<Cow<'a, Path>> + 'a, F: IntoIterator<Item = I>> {
    files: F,
    #[builder(default = false)]
    force: bool,
    #[builder(default = true)]
    preserve_root: bool,
    #[builder(skip)]
    _marker: PhantomData<&'a I>,
}

impl<'a, I: Into<Cow<'a, Path>>, F: IntoIterator<Item = I>> RemoveOp<'a, I, F> {
    /// Consume and run this remove operation.
    ///
    /// # Errors
    ///
    /// Returns the underlying I/O errors that occurred.
    pub fn run(self) -> Result<(), Error> {
        let remove = compat::remove_impl();
        let result = schedule_deletions(self, &remove);
        remove.finish().and(result)
    }
}

#[cfg_attr(
    feature = "tracing",
    tracing::instrument(level = "trace", skip(files, remove))
)]
fn schedule_deletions<'a, I: Into<Cow<'a, Path>>, F: IntoIterator<Item = I>>(
    RemoveOp {
        files,
        force,
        preserve_root,
        _marker: _,
    }: RemoveOp<'a, I, F>,
    remove: &impl DirectoryOp<Cow<'a, Path>>,
) -> Result<(), Error> {
    for file in files {
        let file = file.into();
        if preserve_root && file == Path::new("/") {
            return Err(Error::PreserveRoot);
        }
        let stripped_path = {
            let trailing_slash_stripped = file
                .as_os_str()
                .as_encoded_bytes()
                .strip_suffix(MAIN_SEPARATOR_STR.as_bytes())
                .unwrap_or(file.as_os_str().as_encoded_bytes());
            let path = unsafe { OsStr::from_encoded_bytes_unchecked(trailing_slash_stripped) };
            Path::new(path)
        };

        let is_dir = match stripped_path.symlink_metadata() {
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if force {
                    continue;
                }

                return Err(Error::NotFound {
                    file: stripped_path.to_path_buf(),
                });
            }
            r => r,
        }
        .map_io_err(|| format!("Failed to read metadata for file: {stripped_path:?}"))?
        .is_dir();

        if is_dir {
            remove.run(
                if file.as_os_str().len() == stripped_path.as_os_str().len() {
                    file
                } else {
                    Cow::Owned(stripped_path.to_path_buf())
                },
            )?;
        } else {
            fs::remove_file(stripped_path)
                .map_io_err(|| format!("Failed to delete file: {stripped_path:?}"))?;
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
mod compat {
    use std::{
        borrow::Cow,
        cell::LazyCell,
        env,
        env::{current_dir, set_current_dir},
        ffi::{CStr, CString, OsStr},
        fmt::{Debug, Formatter},
        fs,
        mem::MaybeUninit,
        num::NonZeroUsize,
        ops::{Deref, DerefMut},
        os::{
            fd::{AsFd, OwnedFd},
            unix::ffi::OsStrExt,
        },
        path::{Path, PathBuf},
        ptr,
        ptr::NonNull,
        slice,
        sync::Arc,
        thread,
        thread::JoinHandle,
    };

    use crossbeam_channel::{Receiver, Sender};
    use rustix::{
        fs::{AtFlags, CWD, FileType, Mode, OFlags, RawDir, openat, unlinkat},
        io::Errno,
        mm::{MapFlags, ProtFlags, mmap_anonymous, munmap},
        thread::{UnshareFlags, unshare_unsafe},
    };

    use crate::{
        Error,
        ops::{IoErr, compat::DirectoryOp, concat_cstrs, join_cstr_paths, path_buf_to_cstring},
    };

    struct Impl<LF: FnOnce() -> (Sender<TreeNode>, JoinHandle<Result<(), Error>>)> {
        scheduling: LazyCell<(Sender<TreeNode>, JoinHandle<Result<(), Error>>), LF>,
    }

    pub fn remove_impl<'a>() -> impl DirectoryOp<Cow<'a, Path>> {
        let scheduling = LazyCell::new(|| {
            let (tx, rx) = crossbeam_channel::unbounded();
            (tx, thread::spawn(|| root_worker_thread(rx)))
        });

        Impl { scheduling }
    }

    impl<LF: FnOnce() -> (Sender<TreeNode>, JoinHandle<Result<(), Error>>)>
        DirectoryOp<Cow<'_, Path>> for Impl<LF>
    {
        #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip(self)))]
        fn run(&self, dir: Cow<Path>) -> Result<(), Error> {
            let Self { ref scheduling } = *self;

            let (tasks, _) = &**scheduling;
            tasks
                .send(TreeNode {
                    path: path_buf_to_cstring(dir.into_owned())?,
                    parent: None,
                    messages: tasks.clone(),
                })
                .map_err(|_| Error::Internal)
        }

        #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip(self)))]
        fn finish(self) -> Result<(), Error> {
            let Self { scheduling } = self;

            if let Ok((tasks, thread)) = LazyCell::into_inner(scheduling) {
                drop(tasks);
                thread.join().map_err(|_| Error::Join)??;
            }
            Ok(())
        }
    }

    #[derive(Debug)]
    pub struct DirBuf {
        ptr: NonNull<u8>,
        len: usize,
    }

    impl DirBuf {
        pub fn new() -> rustix::io::Result<Self> {
            let len = 16 * (1 << 20);
            Ok(Self {
                ptr: unsafe {
                    NonNull::new_unchecked(mmap_anonymous(
                        ptr::null_mut(),
                        len,
                        ProtFlags::READ | ProtFlags::WRITE,
                        MapFlags::PRIVATE | MapFlags::NORESERVE,
                    )?)
                }
                .cast(),
                len,
            })
        }
    }

    impl Deref for DirBuf {
        type Target = [MaybeUninit<u8>];

        fn deref(&self) -> &[MaybeUninit<u8>] {
            unsafe { slice::from_raw_parts(self.ptr.as_ptr().cast(), self.len) }
        }
    }

    impl DerefMut for DirBuf {
        fn deref_mut(&mut self) -> &mut Self::Target {
            unsafe { slice::from_raw_parts_mut(self.ptr.as_ptr().cast(), self.len) }
        }
    }

    impl Drop for DirBuf {
        fn drop(&mut self) {
            let _ = unsafe { munmap(self.ptr.as_ptr().cast(), self.len) };
        }
    }

    fn unshare_io() -> Result<(), Error> {
        if env::var_os("NO_UNSHARE").is_none() {
            unsafe { unshare_unsafe(UnshareFlags::FILES | UnshareFlags::FS) }
                .map_io_err(|| "Failed to unshare I/O.")?;
        }
        Ok(())
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip(tasks)))]
    fn root_worker_thread(tasks: Receiver<TreeNode>) -> Result<(), Error> {
        unshare_io()?;

        let mut available_parallelism =
            thread::available_parallelism().map_or(1, NonZeroUsize::get) - 1;

        thread::scope(|scope| {
            let mut threads = Vec::with_capacity(available_parallelism);

            {
                let mut buf = DirBuf::new().map_io_err(|| "Failed to allocate dir buf.")?;
                for message in &tasks {
                    let mut maybe_spawn = || {
                        if available_parallelism > 0 && !tasks.is_empty() {
                            #[cfg(feature = "tracing")]
                            tracing::event!(
                                tracing::Level::TRACE,
                                available_parallelism,
                                "Spawning new thread."
                            );

                            available_parallelism -= 1;
                            threads.push(scope.spawn({
                                let tasks = tasks.clone();
                                || worker_thread(tasks)
                            }));
                        }
                    };
                    maybe_spawn();

                    delete_dir(message, &mut buf, maybe_spawn)?;
                }
            }

            for thread in threads {
                thread.join().map_err(|_| Error::Join)??;
            }
            Ok(())
        })
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip(tasks)))]
    fn worker_thread(tasks: Receiver<TreeNode>) -> Result<(), Error> {
        unshare_io()?;

        let mut buf = DirBuf::new().map_io_err(|| "Failed to allocate dir buf.")?;
        for message in tasks {
            delete_dir(message, &mut buf, || {})?;
        }
        Ok(())
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(level = "info", skip(buf, maybe_spawn))
    )]
    fn delete_dir(
        mut node: TreeNode,
        buf: &mut [MaybeUninit<u8>],
        mut maybe_spawn: impl FnMut(),
    ) -> Result<(), Error> {
        // This retry loop is pretty cursed. All popular Linux file systems
        // handle getdents64 and unlink interleavings correctly, but
        // it's technically not POSIX compliant and thus can fail. We
        // catch the failures by hanlding directory NOTEMPTY errors.
        loop {
            let dir = openat(
                CWD,
                &node.path,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW,
                Mode::empty(),
            )
            .map_io_err(|| format!("Failed to open directory: {:?}", node.path))?;
            let node_ = delete_dir_contents(node, dir, buf, &mut maybe_spawn)?;
            match delete_empty_dir_chain(node_)? {
                UnlinkDirOutcome::Ok => return Ok(()),
                UnlinkDirOutcome::DirNotEmpty(node_) => node = node_,
            }
        }
    }

    #[cfg_attr(
        feature = "tracing",
        tracing::instrument(level = "trace", skip(dir, buf, maybe_spawn))
    )]
    fn delete_dir_contents(
        node: TreeNode,
        dir: OwnedFd,
        buf: &mut [MaybeUninit<u8>],
        mut maybe_spawn: impl FnMut(),
    ) -> Result<Option<TreeNode>, Error> {
        enum Arcable<T> {
            Raw(T),
            Arced(Arc<T>),
        }

        impl<T> Arcable<T> {
            fn into_inner(this: Self) -> Option<T> {
                match this {
                    Self::Raw(t) => Some(t),
                    Self::Arced(arc) => Arc::into_inner(arc),
                }
            }
        }

        impl<T> AsRef<T> for Arcable<T> {
            fn as_ref(&self) -> &T {
                match self {
                    Self::Raw(node) => node,
                    Self::Arced(arc) => arc,
                }
            }
        }

        let mut node = Arcable::Raw(node);
        let mut raw_dir = RawDir::new(&dir, buf);
        while let Some(file) = raw_dir.next() {
            let file =
                file.map_io_err(|| format!("Failed to read directory: {:?}", node.as_ref().path))?;
            {
                let name = file.file_name();
                if name == c"." || name == c".." {
                    continue;
                }
            }

            if file.file_type() != FileType::Directory {
                let file = file.file_name();
                match delete_file(&dir, file) {
                    Ok(()) => continue,
                    Err(Errno::ISDIR) => (),
                    Err(error) => {
                        return Err(Error::Io {
                            error: error.into(),
                            context: format!(
                                "Failed to delete file: {:?}",
                                join_cstr_paths(&node.as_ref().path, file)
                            )
                            .into(),
                        });
                    }
                }
            }

            if node.as_ref().path.as_bytes_with_nul().len() + file.file_name().count_bytes() >= 4096
            {
                long_path_fallback_deletion(&node.as_ref().path, file.file_name())?;
                continue;
            }

            maybe_spawn();

            let node = match node {
                Arcable::Raw(raw) => {
                    let arc = Arc::new(raw);
                    node = Arcable::Arced(arc.clone());
                    arc
                }
                Arcable::Arced(ref node) => node.clone(),
            };
            node.messages
                .send(TreeNode {
                    path: concat_cstrs(&node.path, file.file_name()),
                    parent: Some(node.clone()),
                    messages: node.messages.clone(),
                })
                .map_err(|_| Error::Internal)?;
        }

        Ok(Arcable::into_inner(node))
    }

    enum UnlinkDirOutcome {
        Ok,
        DirNotEmpty(TreeNode),
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace"))]
    fn delete_empty_dir_chain(mut node: Option<TreeNode>) -> Result<UnlinkDirOutcome, Error> {
        let mut result = Ok(());
        while let Some(node_) = node {
            if result.is_ok() {
                // We don't use ? here and also don't break out of the loop so
                // that we continue to drain the linked list
                // without overflowing the drop stack
                match unlinkat(CWD, &node_.path, AtFlags::REMOVEDIR) {
                    Err(Errno::NOTEMPTY) => {
                        return Ok(UnlinkDirOutcome::DirNotEmpty(node_));
                    }
                    r => {
                        result = r
                            .map_io_err(|| format!("Failed to delete directory: {:?}", node_.path));
                    }
                }
            }
            node = node_.parent.and_then(Arc::into_inner);
        }
        result.map(|()| UnlinkDirOutcome::Ok)
    }

    #[cfg_attr(feature = "tracing", tracing::instrument(level = "debug", skip(dir)))]
    fn delete_file(dir: impl AsFd, file: &CStr) -> rustix::io::Result<()> {
        unlinkat(&dir, file, AtFlags::empty())
    }

    #[cold]
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace"))]
    fn long_path_fallback_deletion(parent: &CString, child: &CStr) -> Result<(), Error> {
        struct CurrentDir(PathBuf);

        impl CurrentDir {
            fn new() -> Result<Self, Error> {
                Ok(Self(
                    current_dir().map_io_err(|| "Failed to get current directory")?,
                ))
            }
        }

        impl Drop for CurrentDir {
            fn drop(&mut self) {
                set_current_dir(&self.0).expect("Failed to restore current dir");
            }
        }

        let _guard = CurrentDir::new()?;
        {
            let parent = Path::new(OsStr::from_bytes(parent.as_bytes()));
            set_current_dir(parent)
                .map_io_err(|| format!("Failed to set current directory: {parent:?}"))?;
        }
        {
            let child = Path::new(OsStr::from_bytes(child.to_bytes()));
            fs::remove_dir_all(child)
                .map_io_err(|| format!("Failed to delete directory and its contents: {child:?}"))?;
        }
        Ok(())
    }

    struct TreeNode {
        path: CString,
        parent: Option<Arc<Self>>,
        messages: Sender<Self>,
    }

    impl Debug for TreeNode {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            self.path.fmt(f)
        }
    }
}

#[cfg(all(not(target_os = "linux"), not(target_os = "windows")))]
mod compat {
    use std::{
        borrow::Cow,
        cell::LazyCell,
        env,
        ffi::{CStr, CString, OsStr},
        io,
        num::NonZeroUsize,
        os::{
            fd::{AsRawFd, BorrowedFd},
            unix::ffi::{OsStrExt, OsStringExt},
        },
        path::{Path, PathBuf},
        sync::atomic::{AtomicUsize, Ordering},
        thread,
    };

    use rayon::{ThreadPool, ThreadPoolBuilder, prelude::*};
    use rustix::{
        fs::{AtFlags, CWD, Dir, FileType, Mode, OFlags, openat, statat, unlinkat},
        process::{Resource, getrlimit},
    };

    use crate::{
        Error,
        ops::{IoErr, compat::DirectoryOp},
    };


    /// Directories with more files than this have their unlinks split into
    /// parallel chunks of this size.
    const FILE_CHUNK_SIZE: usize = 1024;

    /// Paths at least this long can't be opened directly (macOS's `PATH_MAX`
    /// is 1024, minus room for a `NAME_MAX` child), so their parents must
    /// keep a descriptor open for relative access regardless of the budget.
    const MAX_OPENABLE_PATH_LEN: usize = 1024 - 256;

    struct Impl {
        pool: LazyCell<Option<ThreadPool>>,
    }

    pub fn remove_impl<'a>() -> impl DirectoryOp<Cow<'a, Path>> {
        Impl {
            pool: LazyCell::new(build_pool),
        }
    }

    fn build_pool() -> Option<ThreadPool> {
        let threads = env::var("RAYON_NUM_THREADS")
            .ok()
            .and_then(|n| n.parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or_else(default_threads);
        ThreadPoolBuilder::new().num_threads(threads).build().ok()
    }

    /// Deletion is bottlenecked on kernel and file system locks (the
    /// FSEvents queue, the name cache, APFS metadata), so past a point extra
    /// threads only add contention and make deletion slower. On Apple
    /// Silicon, the fastest thread count measured on an Xcode.app tree was
    /// half the performance cores (5 on a 10P M4 Pro, 6 on a 12P M4 Max);
    /// using every core was 20-40% slower.
    fn default_threads() -> usize {
        let cores = performance_cores().unwrap_or_else(|| {
            thread::available_parallelism().map_or(1, NonZeroUsize::get)
        });
        (cores / 2).clamp(2, 8)
    }

    #[cfg(target_os = "macos")]
    fn performance_cores() -> Option<usize> {
        let mut cores: libc::c_int = 0;
        let mut len = size_of::<libc::c_int>();
        let ret = unsafe {
            libc::sysctlbyname(
                c"hw.perflevel0.physicalcpu".as_ptr(),
                (&raw mut cores).cast(),
                &raw mut len,
                std::ptr::null_mut(),
                0,
            )
        };
        (ret == 0 && len == size_of::<libc::c_int>() && cores > 0)
            .then(|| usize::try_from(cores).ok())
            .flatten()
    }

    #[cfg(not(target_os = "macos"))]
    fn performance_cores() -> Option<usize> {
        None
    }

    impl DirectoryOp<Cow<'_, Path>> for Impl {
        #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip(self)))]
        fn run(&self, dir: Cow<Path>) -> Result<(), Error> {
            let name = CString::new(dir.as_os_str().as_bytes()).map_err(|_| Error::BadPath)?;
            let root = Ancestor {
                parent: None,
                name: &name,
                path_len: name.count_bytes(),
            };
            let fd_budget = AtomicUsize::new(fd_budget());
            let delete = || delete_dir(Some(CWD), &root, &fd_budget);
            match &*self.pool {
                Some(pool) => pool.install(delete),
                // Couldn't spawn our own threads, so fall back to the global pool.
                None => delete(),
            }
        }

        #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip(self)))]
        fn finish(self) -> Result<(), Error> {
            Ok(())
        }
    }

    /// The chain of names leading to the directory being deleted, used to
    /// reconstruct full paths for error messages and fd-budget fallbacks.
    struct Ancestor<'a> {
        parent: Option<&'a Ancestor<'a>>,
        name: &'a CStr,
        path_len: usize,
    }

    impl<'a> Ancestor<'a> {
        fn child(&'a self, name: &'a CStr) -> Self {
            Self {
                parent: Some(self),
                name,
                path_len: self.path_len + 1 + name.count_bytes(),
            }
        }

        fn path(&self) -> PathBuf {
            let mut names = Vec::new();
            let mut node = Some(self);
            while let Some(n) = node {
                names.push(Path::new(OsStr::from_bytes(n.name.to_bytes())));
                node = n.parent;
            }
            names.into_iter().rev().collect()
        }

        fn child_path(&self, name: &CStr) -> PathBuf {
            self.path().join(OsStr::from_bytes(name.to_bytes()))
        }
    }

    /// Deletes the directory `node.name` inside `parent`, or the directory at
    /// `node.path()` if `parent` is `None`.
    ///
    /// Operations are relative to open directory descriptors so the kernel
    /// doesn't re-walk the full path for each one. Keeping a directory's
    /// descriptor open while its subdirectories are deleted costs one
    /// descriptor per level though, so that's capped by `fd_budget`: once the
    /// budget is spent, a directory closes its descriptor before recursing and
    /// its children are opened by full path instead (each of which may then
    /// start a new chain of descriptors).
    #[cfg_attr(feature = "tracing", tracing::instrument(level = "info", skip_all))]
    fn delete_dir(
        parent: Option<BorrowedFd<'_>>,
        node: &Ancestor<'_>,
        fd_budget: &AtomicUsize,
    ) -> Result<(), Error> {
        let full_path;
        let (at, name) = match parent {
            Some(parent) => (parent, node.name),
            None => {
                full_path = CString::new(node.path().into_os_string().into_vec())
                    .map_err(|_| Error::BadPath)?;
                (CWD, full_path.as_c_str())
            }
        };

        let fd = openat(
            at,
            name,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)
        .map_io_err(|| format!("Failed to open directory: {:?}", node.path()))?;
        let mut dir = Dir::new(fd)
            .map_err(io::Error::from)
            .map_io_err(|| format!("Failed to open directory: {:?}", node.path()))?;
        // SAFETY: `dir` owns this descriptor and is only dropped after the last
        // use of `dir_fd` below.
        let dir_fd = unsafe {
            BorrowedFd::borrow_raw(
                dir.fd()
                    .map_err(io::Error::from)
                    .map_io_err(|| format!("Failed to open directory: {:?}", node.path()))?
                    .as_raw_fd(),
            )
        };

        // Read everything up front rather than interleaving unlinks with
        // readdir, whose behavior under concurrent modification isn't
        // guaranteed.
        let mut files = Vec::new();
        let mut dirs = Vec::new();
        while let Some(entry) = dir.read() {
            let entry = entry
                .map_err(io::Error::from)
                .map_io_err(|| format!("Failed to read directory: {:?}", node.path()))?;
            let name = entry.file_name();
            if name == c"." || name == c".." {
                continue;
            }
            let is_dir = match entry.file_type() {
                FileType::Directory => true,
                FileType::Unknown => {
                    let stat = statat(dir_fd, name, AtFlags::SYMLINK_NOFOLLOW)
                        .map_err(io::Error::from)
                        .map_io_err(|| {
                            format!(
                                "Failed to read metadata for file: {:?}",
                                node.child_path(name)
                            )
                        })?;
                    FileType::from_raw_mode(stat.st_mode) == FileType::Directory
                }
                _ => false,
            };
            if is_dir {
                dirs.push(name.to_owned());
            } else {
                files.push(name.to_owned());
            }
        }

        let unlink = |name: &CString| {
            unlinkat(dir_fd, name.as_c_str(), AtFlags::empty())
                .map_err(io::Error::from)
                .map_io_err(|| format!("Failed to delete file: {:?}", node.child_path(name)))
        };
        if files.len() > FILE_CHUNK_SIZE {
            files
                .par_chunks(FILE_CHUNK_SIZE)
                .try_for_each(|chunk| chunk.iter().try_for_each(&unlink))?;
        } else {
            files.iter().try_for_each(&unlink)?;
        }

        if !dirs.is_empty() {
            let recurse = |parent: Option<BorrowedFd<'_>>| {
                dirs.par_iter()
                    .try_for_each(|name| delete_dir(parent, &node.child(name), fd_budget))
            };
            let permit = FdPermit::acquire(fd_budget);
            if permit.is_some() || node.path_len >= MAX_OPENABLE_PATH_LEN {
                recurse(Some(dir_fd))?;
                drop(permit);
            } else {
                drop(dir);
                recurse(None)?;
                return remove_empty_dir(at, name, node);
            }
        }
        drop(dir);

        remove_empty_dir(at, name, node)
    }

    fn remove_empty_dir(at: BorrowedFd<'_>, name: &CStr, node: &Ancestor<'_>) -> Result<(), Error> {
        unlinkat(at, name, AtFlags::REMOVEDIR)
            .map_err(io::Error::from)
            .map_io_err(|| format!("Failed to delete directory: {:?}", node.path()))
    }

    /// Permission to keep one directory descriptor open while recursing.
    struct FdPermit<'a>(&'a AtomicUsize);

    impl<'a> FdPermit<'a> {
        fn acquire(budget: &'a AtomicUsize) -> Option<Self> {
            budget
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .ok()
                .map(|_| Self(budget))
        }
    }

    impl Drop for FdPermit<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// How many directory descriptors we may hold open at once: half the soft
    /// `RLIMIT_NOFILE`, leaving the rest for transient opens and the rest of
    /// the process.
    fn fd_budget() -> usize {
        const MAX: usize = 4096;
        getrlimit(Resource::Nofile)
            .current
            .map_or(MAX, |n| usize::try_from(n / 2).unwrap_or(MAX))
            .min(MAX)
    }
}

#[cfg(target_os = "windows")]
mod compat {
    use std::{borrow::Cow, path::Path};

    use remove_dir_all::remove_dir_all;

    use crate::{
        Error,
        ops::{IoErr, compat::DirectoryOp},
    };

    struct Impl;

    pub fn remove_impl<'a>() -> impl DirectoryOp<Cow<'a, Path>> {
        Impl
    }

    impl DirectoryOp<Cow<'_, Path>> for Impl {
        #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip(self)))]
        fn run(&self, dir: Cow<Path>) -> Result<(), Error> {
            remove_dir_all(&dir).map_io_err(|| format!("Failed to delete directory: {dir:?}"))
        }

        #[cfg_attr(feature = "tracing", tracing::instrument(level = "trace", skip(self)))]
        fn finish(self) -> Result<(), Error> {
            Ok(())
        }
    }
}

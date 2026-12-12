use anyhow::{Context, Result, bail};
#[cfg(windows)]
use std::io::Read;
use std::{
    fs,
    io::Write,
    path::{Path, PathBuf},
};

#[derive(Clone)]
pub struct SecretStore {
    dir: PathBuf,
}

#[derive(Debug)]
pub(crate) struct UnsafeSecret;

impl std::fmt::Display for UnsafeSecret {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("secret storage is unsafe")
    }
}
impl std::error::Error for UnsafeSecret {}

pub(crate) fn secret_is_unavailable(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause.downcast_ref::<UnsafeSecret>().is_some()
            || cause
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            || cause
                .downcast_ref::<std::env::VarError>()
                .is_some_and(|error| matches!(error, std::env::VarError::NotPresent))
    })
}

impl SecretStore {
    pub fn new(data_dir: impl AsRef<Path>) -> Result<Self> {
        let dir = data_dir.as_ref().join("secrets");
        reject_reparse_components(data_dir.as_ref())?;
        fs::create_dir_all(data_dir.as_ref()).context("create data directory")?;
        reject_reparse_components(data_dir.as_ref())?;
        #[cfg(windows)]
        ensure_windows_secret_directory(&dir).context("secure secret directory")?;
        #[cfg(unix)]
        ensure_unix_secret_directory(&dir)?;
        #[cfg(not(any(windows, unix)))]
        fs::create_dir_all(&dir).context("create secret directory")?;
        reject_reparse_components(&dir)?;
        Ok(Self { dir })
    }

    pub fn put(&self, value: &str) -> Result<String> {
        if value.is_empty() {
            bail!("API key cannot be empty");
        }
        let id = uuid::Uuid::new_v4().simple().to_string();
        let target = self.dir.join(format!("{id}.key"));
        let temp = self.dir.join(format!(".{id}.tmp"));
        reject_reparse_components(&self.dir)?;
        #[cfg(unix)]
        ensure_unix_secret_directory(&self.dir)?;
        #[cfg(windows)]
        ensure_windows_secret_directory(&self.dir).context("verify secret directory")?;
        #[cfg(windows)]
        let mut file = create_windows_secret_file(&temp).context("create secured secret file")?;
        #[cfg(not(windows))]
        let mut options = fs::OpenOptions::new();
        #[cfg(not(windows))]
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        #[cfg(not(windows))]
        let mut file = options.open(&temp).context("create secret file")?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Err(error) = file.set_permissions(fs::Permissions::from_mode(0o600)) {
                drop(file);
                let _ = fs::remove_file(&temp);
                return Err(error).context("secure secret file permissions");
            }
        }
        let write_result = file
            .write_all(value.as_bytes())
            .and_then(|_| file.sync_all());
        if let Err(err) = write_result {
            drop(file);
            let _ = fs::remove_file(&temp);
            return Err(err).context("write secret file");
        }
        drop(file);
        #[cfg(windows)]
        if let Err(error) = ensure_windows_secret_directory(&self.dir) {
            let _ = fs::remove_file(&temp);
            return Err(error).context("verify secret directory before install");
        }
        if let Err(error) = reject_reparse_components(&self.dir) {
            let _ = fs::remove_file(&temp);
            return Err(error);
        }
        if let Err(error) = fs::rename(&temp, &target) {
            let _ = fs::remove_file(&temp);
            return Err(error).context("atomically install secret");
        }
        Ok(format!("file:{id}.key"))
    }

    pub fn get(&self, reference: &str) -> Result<String> {
        let name = reference
            .strip_prefix("file:")
            .ok_or_else(|| anyhow::anyhow!("invalid secret reference"))?;
        if name.len() != 36
            || !name.ends_with(".key")
            || !name[..32].bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(UnsafeSecret.into());
        }
        let path = self.dir.join(name);
        reject_reparse_components(&path)?;
        let meta = fs::symlink_metadata(&path).context("secret is not configured")?;
        if !meta.is_file() || is_reparse_point(&meta) {
            return Err(UnsafeSecret.into());
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if meta.permissions().mode() & 0o777 != 0o600 {
                return Err(anyhow::Error::new(UnsafeSecret)
                    .context("secret file permissions must be 0600"));
            }
        }
        #[cfg(windows)]
        let value = {
            let mut file = open_windows_secret_file(&path).context("open secured secret file")?;
            let mut value = String::new();
            file.read_to_string(&mut value)
                .context("read secret file")?;
            value
        };
        #[cfg(not(windows))]
        let value = fs::read_to_string(path).context("read secret file")?;
        if value.is_empty() {
            return Err(anyhow::Error::new(UnsafeSecret).context("secret value is empty"));
        }
        Ok(value)
    }

    pub fn delete(&self, reference: &str) -> Result<bool> {
        let name = reference
            .strip_prefix("file:")
            .ok_or_else(|| anyhow::anyhow!("invalid secret reference"))?;
        if name.len() != 36
            || !name.ends_with(".key")
            || !name[..32].bytes().all(|b| b.is_ascii_hexdigit())
        {
            bail!("invalid secret reference");
        }
        let path = self.dir.join(name);
        reject_reparse_components(&path)?;
        match fs::remove_file(path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error).context("delete secret file"),
        }
    }
}

fn reject_reparse_components(path: &Path) -> Result<()> {
    let mut current = Some(path);
    while let Some(candidate) = current {
        match fs::symlink_metadata(candidate) {
            Ok(metadata) if is_reparse_point(&metadata) => {
                return Err(anyhow::Error::new(UnsafeSecret)
                    .context("secret path contains a symlink or reparse point"));
            }
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error).context("inspect secret path"),
        }
        current = candidate.parent();
    }
    Ok(())
}

#[cfg(unix)]
fn ensure_unix_secret_directory(path: &Path) -> Result<()> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    unsafe extern "C" {
        fn geteuid() -> u32;
    }
    let mut builder = fs::DirBuilder::new();
    builder.mode(0o700);
    match builder.create(path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(error).context("create private secret directory"),
    }
    reject_reparse_components(path)?;
    let expected = fs::symlink_metadata(path).context("inspect secret directory")?;
    let directory = fs::File::open(path).context("open secret directory")?;
    let actual = directory
        .metadata()
        .context("inspect opened secret directory")?;
    if !actual.is_dir()
        || actual.uid() != unsafe { geteuid() }
        || actual.dev() != expected.dev()
        || actual.ino() != expected.ino()
    {
        return Err(anyhow::Error::new(UnsafeSecret)
            .context("secret directory must be owned by the service user"));
    }
    directory
        .set_permissions(fs::Permissions::from_mode(0o700))
        .context("set secret directory permissions to 0700")?;
    Ok(())
}

#[cfg(unix)]
fn is_reparse_point(metadata: &fs::Metadata) -> bool {
    metadata.file_type().is_symlink()
}

#[cfg(windows)]
fn is_reparse_point(metadata: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    metadata.file_attributes()
        & windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT
        != 0
}

#[cfg(windows)]
fn create_windows_secret_file(path: &Path) -> Result<fs::File> {
    use std::{
        mem,
        os::windows::{ffi::OsStrExt, io::FromRawHandle},
        ptr,
    };
    use windows_sys::Win32::{
        Foundation::{GENERIC_READ, GENERIC_WRITE, INVALID_HANDLE_VALUE},
        Security::{
            ACL, ACL_REVISION, AddAccessAllowedAce, InitializeAcl, InitializeSecurityDescriptor,
            SE_DACL_PROTECTED, SECURITY_ATTRIBUTES, SECURITY_DESCRIPTOR,
            SetSecurityDescriptorControl, SetSecurityDescriptorDacl, SetSecurityDescriptorOwner,
        },
        Storage::FileSystem::{
            CREATE_NEW, CreateFileW, FILE_ALL_ACCESS, FILE_ATTRIBUTE_NORMAL,
            FILE_FLAG_OPEN_REPARSE_POINT, READ_CONTROL,
        },
        System::SystemServices::SECURITY_DESCRIPTOR_REVISION,
    };
    let user = current_user_sid()?;
    let sid = unsafe {
        (*(user
            .as_ptr()
            .cast::<windows_sys::Win32::Security::TOKEN_USER>()))
        .User
        .Sid
    };
    if sid.is_null() {
        bail!("cannot resolve service user ACL");
    }
    let sid_len = unsafe { windows_sys::Win32::Security::GetLengthSid(sid) as usize };
    let acl_len = mem::size_of::<ACL>()
        .checked_add(
            mem::size_of::<windows_sys::Win32::Security::ACCESS_ALLOWED_ACE>()
                - mem::size_of::<u32>(),
        )
        .and_then(|size| size.checked_add(sid_len))
        .ok_or_else(|| anyhow::anyhow!("service user ACL size overflow"))?;
    let mut acl_storage = vec![0usize; acl_len.div_ceil(mem::size_of::<usize>())];
    let acl = acl_storage.as_mut_ptr().cast::<ACL>();
    if unsafe { InitializeAcl(acl, acl_len as u32, ACL_REVISION) } == 0
        || unsafe { AddAccessAllowedAce(acl, ACL_REVISION, FILE_ALL_ACCESS, sid) } == 0
    {
        bail!("cannot construct service user ACL");
    }
    let mut descriptor = SECURITY_DESCRIPTOR::default();
    if unsafe {
        InitializeSecurityDescriptor(
            (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(),
            SECURITY_DESCRIPTOR_REVISION,
        )
    } == 0
        || unsafe {
            SetSecurityDescriptorOwner((&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(), sid, 0)
        } == 0
        || unsafe {
            SetSecurityDescriptorDacl(
                (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(),
                1,
                acl,
                0,
            )
        } == 0
        || unsafe {
            SetSecurityDescriptorControl(
                (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(),
                SE_DACL_PROTECTED,
                SE_DACL_PROTECTED,
            )
        } == 0
    {
        bail!("cannot construct protected secret descriptor");
    }
    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(),
        bInheritHandle: 0,
    };
    let wide_path: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let handle = unsafe {
        CreateFileW(
            wide_path.as_ptr(),
            GENERIC_READ | GENERIC_WRITE | READ_CONTROL,
            0,
            &mut attributes,
            CREATE_NEW,
            FILE_ATTRIBUTE_NORMAL | FILE_FLAG_OPEN_REPARSE_POINT,
            ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        bail!("cannot create protected secret file");
    }
    let file = unsafe { fs::File::from_raw_handle(handle) };
    if let Err(error) = verify_windows_secret_acl(&file, sid) {
        drop(file);
        let _ = fs::remove_file(path);
        return Err(error).context("verify protected secret file");
    }
    Ok(file)
}

#[cfg(windows)]
fn ensure_windows_secret_directory(path: &Path) -> Result<()> {
    use std::{
        mem,
        os::windows::{ffi::OsStrExt, io::FromRawHandle},
        ptr,
    };
    use windows_sys::Win32::{
        Foundation::{INVALID_HANDLE_VALUE, LocalFree},
        Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT, SetSecurityInfo},
        Security::{
            ACL, ACL_REVISION, AddAccessAllowedAce, InitializeAcl, InitializeSecurityDescriptor,
            SE_DACL_PROTECTED, SECURITY_ATTRIBUTES, SECURITY_DESCRIPTOR,
            SetSecurityDescriptorControl, SetSecurityDescriptorDacl, SetSecurityDescriptorOwner,
        },
        Storage::FileSystem::{
            CreateDirectoryW, CreateFileW, FILE_ALL_ACCESS, FILE_ATTRIBUTE_DIRECTORY,
            FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_TAG_INFO, FILE_FLAG_BACKUP_SEMANTICS,
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_LIST_DIRECTORY, FILE_READ_ATTRIBUTES,
            FileAttributeTagInfo, OPEN_EXISTING, READ_CONTROL, WRITE_DAC,
        },
        System::SystemServices::SECURITY_DESCRIPTOR_REVISION,
    };
    let user = current_user_sid()?;
    let sid = unsafe {
        (*(user
            .as_ptr()
            .cast::<windows_sys::Win32::Security::TOKEN_USER>()))
        .User
        .Sid
    };
    if sid.is_null() {
        bail!("cannot resolve service user ACL");
    }

    let sid_len = unsafe { windows_sys::Win32::Security::GetLengthSid(sid) as usize };
    let acl_len = mem::size_of::<ACL>()
        .checked_add(
            mem::size_of::<windows_sys::Win32::Security::ACCESS_ALLOWED_ACE>()
                - mem::size_of::<u32>(),
        )
        .and_then(|size| size.checked_add(sid_len))
        .ok_or_else(|| anyhow::anyhow!("service user ACL size overflow"))?;
    let mut acl_storage = vec![0usize; acl_len.div_ceil(mem::size_of::<usize>())];
    let acl = acl_storage.as_mut_ptr().cast::<ACL>();
    if unsafe { InitializeAcl(acl, acl_len as u32, ACL_REVISION) } == 0
        || unsafe { AddAccessAllowedAce(acl, ACL_REVISION, FILE_ALL_ACCESS, sid) } == 0
    {
        bail!("cannot construct service user ACL");
    }
    let mut descriptor = SECURITY_DESCRIPTOR::default();
    if unsafe {
        InitializeSecurityDescriptor(
            (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(),
            SECURITY_DESCRIPTOR_REVISION,
        )
    } == 0
        || unsafe {
            SetSecurityDescriptorOwner((&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(), sid, 0)
        } == 0
        || unsafe {
            SetSecurityDescriptorDacl(
                (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(),
                1,
                acl,
                0,
            )
        } == 0
        || unsafe {
            SetSecurityDescriptorControl(
                (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(),
                SE_DACL_PROTECTED,
                SE_DACL_PROTECTED,
            )
        } == 0
    {
        bail!("cannot construct protected secret directory descriptor");
    }
    let mut attributes = SECURITY_ATTRIBUTES {
        nLength: mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: (&mut descriptor as *mut SECURITY_DESCRIPTOR).cast(),
        bInheritHandle: 0,
    };
    let wide_path: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    unsafe {
        CreateDirectoryW(wide_path.as_ptr(), &mut attributes);
    }

    let handle = unsafe {
        CreateFileW(
            wide_path.as_ptr(),
            READ_CONTROL | WRITE_DAC | FILE_READ_ATTRIBUTES | FILE_LIST_DIRECTORY,
            0,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
            ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        bail!("cannot open secret directory without following reparse points");
    }
    let directory = unsafe { fs::File::from_raw_handle(handle) };
    let mut tag = FILE_ATTRIBUTE_TAG_INFO::default();
    if unsafe {
        windows_sys::Win32::Storage::FileSystem::GetFileInformationByHandleEx(
            handle,
            FileAttributeTagInfo,
            (&mut tag as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            mem::size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    } == 0
        || tag.FileAttributes & FILE_ATTRIBUTE_DIRECTORY == 0
        || tag.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        bail!("secret directory is not a regular directory");
    }
    let mut existing_owner = ptr::null_mut();
    let mut existing_descriptor = ptr::null_mut();
    let owner_status = unsafe {
        GetSecurityInfo(
            handle,
            SE_FILE_OBJECT,
            windows_sys::Win32::Security::OWNER_SECURITY_INFORMATION,
            &mut existing_owner,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            &mut existing_descriptor,
        )
    };
    let owner_matches = owner_status == 0
        && !existing_owner.is_null()
        && unsafe { windows_sys::Win32::Security::EqualSid(existing_owner, sid) != 0 };
    if !existing_descriptor.is_null() {
        unsafe {
            LocalFree(existing_descriptor);
        }
    }
    if !owner_matches {
        bail!("secret directory must be owned by the service user");
    }
    let status = unsafe {
        SetSecurityInfo(
            handle,
            SE_FILE_OBJECT,
            windows_sys::Win32::Security::DACL_SECURITY_INFORMATION
                | windows_sys::Win32::Security::PROTECTED_DACL_SECURITY_INFORMATION,
            ptr::null_mut(),
            ptr::null_mut(),
            acl,
            ptr::null_mut(),
        )
    };
    if status != 0 {
        bail!("cannot establish secret directory ACL");
    }
    verify_windows_secret_acl(&directory, sid).context("verify secret directory ACL")
}

#[cfg(windows)]
fn open_windows_secret_file(path: &Path) -> Result<fs::File> {
    use std::{
        mem,
        os::windows::{ffi::OsStrExt, io::FromRawHandle},
        ptr,
    };
    use windows_sys::Win32::{
        Foundation::{GetLastError, INVALID_HANDLE_VALUE},
        Storage::FileSystem::{
            CreateFileW, FILE_ATTRIBUTE_REPARSE_POINT, FILE_ATTRIBUTE_TAG_INFO,
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FileAttributeTagInfo, OPEN_EXISTING,
            READ_CONTROL,
        },
    };
    let user = current_user_sid()?;
    let sid = unsafe {
        (*(user
            .as_ptr()
            .cast::<windows_sys::Win32::Security::TOKEN_USER>()))
        .User
        .Sid
    };
    if sid.is_null() {
        bail!("cannot resolve service user ACL");
    }
    let wide_path: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
    let handle = unsafe {
        CreateFileW(
            wide_path.as_ptr(),
            windows_sys::Win32::Foundation::GENERIC_READ | READ_CONTROL,
            FILE_SHARE_READ,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_OPEN_REPARSE_POINT,
            ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        let error = unsafe { GetLastError() } as i32;
        if error == 2 || error == 3 {
            return Err(std::io::Error::from_raw_os_error(error))
                .context("secret is not configured");
        }
        bail!("cannot open secret file without following reparse points");
    }
    let file = unsafe { fs::File::from_raw_handle(handle) };
    let mut attributes = FILE_ATTRIBUTE_TAG_INFO::default();
    if unsafe {
        windows_sys::Win32::Storage::FileSystem::GetFileInformationByHandleEx(
            handle,
            FileAttributeTagInfo,
            (&mut attributes as *mut FILE_ATTRIBUTE_TAG_INFO).cast(),
            mem::size_of::<FILE_ATTRIBUTE_TAG_INFO>() as u32,
        )
    } == 0
        || attributes.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
    {
        return Err(anyhow::Error::new(UnsafeSecret)
            .context("secret file is a reparse point or could not be verified"));
    }
    verify_windows_secret_acl(&file, sid)
        .map_err(|error| anyhow::Error::new(UnsafeSecret).context(error))?;
    Ok(file)
}

#[cfg(windows)]
fn verify_windows_secret_acl(
    file: &fs::File,
    service_sid: windows_sys::Win32::Security::PSID,
) -> Result<()> {
    use std::{os::windows::io::AsRawHandle, ptr};
    use windows_sys::Win32::{
        Foundation::LocalFree,
        Security::Authorization::{GetSecurityInfo, SE_FILE_OBJECT},
        Security::{
            ACCESS_ALLOWED_ACE, DACL_SECURITY_INFORMATION, EqualSid, GetAce,
            GetSecurityDescriptorControl, GetSecurityDescriptorDacl, OWNER_SECURITY_INFORMATION,
            SE_DACL_PROTECTED,
        },
        Storage::FileSystem::FILE_ALL_ACCESS,
        System::SystemServices::ACCESS_ALLOWED_ACE_TYPE,
    };
    let mut owner = ptr::null_mut();
    let mut dacl = ptr::null_mut();
    let mut descriptor = ptr::null_mut();
    let status = unsafe {
        GetSecurityInfo(
            file.as_raw_handle().cast(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            ptr::null_mut(),
            &mut dacl,
            ptr::null_mut(),
            &mut descriptor,
        )
    };
    if status != 0 {
        bail!("cannot read secret file ACL");
    }
    let valid = unsafe {
        let mut control = 0u16;
        let mut revision = 0u32;
        let mut dacl_present = 0;
        let mut dacl_defaulted = 0;
        let mut verified_dacl = ptr::null_mut();
        let descriptor_valid =
            GetSecurityDescriptorControl(descriptor, &mut control, &mut revision) != 0
                && GetSecurityDescriptorDacl(
                    descriptor,
                    &mut dacl_present,
                    &mut verified_dacl,
                    &mut dacl_defaulted,
                ) != 0;
        if !descriptor_valid
            || control & SE_DACL_PROTECTED == 0
            || dacl_present == 0
            || verified_dacl.is_null()
            || verified_dacl != dacl
        {
            false
        } else if owner.is_null()
            || (*verified_dacl).AceCount != 1
            || EqualSid(owner, service_sid) == 0
        {
            false
        } else {
            let mut raw_ace = ptr::null_mut();
            if GetAce(verified_dacl, 0, &mut raw_ace) == 0 || raw_ace.is_null() {
                false
            } else {
                let ace = &*raw_ace.cast::<ACCESS_ALLOWED_ACE>();
                let ace_sid = ptr::addr_of!(ace.SidStart).cast_mut().cast();
                ace.Header.AceType == ACCESS_ALLOWED_ACE_TYPE as u8
                    && ace.Mask == FILE_ALL_ACCESS
                    && EqualSid(ace_sid, service_sid) != 0
            }
        }
    };
    if !descriptor.is_null() {
        unsafe {
            LocalFree(descriptor);
        }
    }
    if !valid {
        bail!("service user ACL verification failed");
    }
    Ok(())
}

#[cfg(windows)]
fn current_user_sid() -> Result<Vec<usize>> {
    use std::mem;
    use windows_sys::Win32::{
        Foundation::CloseHandle,
        Security::{GetTokenInformation, TOKEN_QUERY, TOKEN_USER, TokenUser},
        System::Threading::{GetCurrentProcess, OpenProcessToken},
    };
    let mut token = std::ptr::null_mut();
    if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut token) } == 0 {
        bail!("cannot query service user ACL");
    }
    let mut bytes = 0u32;
    unsafe {
        GetTokenInformation(token, TokenUser, std::ptr::null_mut(), 0, &mut bytes);
    }
    if bytes < mem::size_of::<TOKEN_USER>() as u32 {
        unsafe {
            CloseHandle(token);
        }
        bail!("cannot query service user ACL");
    }
    let mut aligned = vec![0usize; (bytes as usize).div_ceil(mem::size_of::<usize>())];
    let ok = unsafe {
        GetTokenInformation(
            token,
            TokenUser,
            aligned.as_mut_ptr().cast(),
            bytes,
            &mut bytes,
        )
    };
    unsafe {
        CloseHandle(token);
    }
    if ok == 0 || bytes < mem::size_of::<TOKEN_USER>() as u32 {
        bail!("cannot query service user ACL");
    }
    let sid = unsafe { (*(aligned.as_ptr().cast::<TOKEN_USER>())).User.Sid };
    if sid.is_null() {
        bail!("cannot resolve service user ACL");
    }
    Ok(aligned)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn file_secrets_round_trip_without_path_control() {
        let dir = tempfile::tempdir().unwrap();
        let store = SecretStore::new(dir.path()).unwrap();
        let reference = store.put("test-secret-value").unwrap();
        assert_eq!(store.get(&reference).unwrap(), "test-secret-value");
        assert!(store.get("file:../../secret.key").is_err());
    }

    #[test]
    fn truncated_key_file_is_reported_as_unavailable() {
        let dir = tempfile::tempdir().unwrap();
        let store = SecretStore::new(dir.path()).unwrap();
        let reference = store.put("test-secret-value").unwrap();
        let name = reference.strip_prefix("file:").unwrap();
        fs::write(store.dir.join(name), b"").unwrap();

        let error = store.get(&reference).unwrap_err();
        assert!(secret_is_unavailable(&error));
    }

    #[test]
    fn concurrent_readers_can_share_a_secret() {
        let dir = tempfile::tempdir().unwrap();
        let store = SecretStore::new(dir.path()).unwrap();
        let reference = store.put("concurrent-secret-value").unwrap();
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let store = store.clone();
                let reference = reference.clone();
                scope.spawn(move || {
                    assert_eq!(store.get(&reference).unwrap(), "concurrent-secret-value")
                });
            }
        });
    }

    #[test]
    fn only_missing_or_unsafe_secrets_are_reported_unavailable() {
        let missing = anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::NotFound));
        let transient =
            anyhow::Error::new(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        assert!(secret_is_unavailable(&missing));
        assert!(!secret_is_unavailable(&transient));
        assert!(secret_is_unavailable(&UnsafeSecret.into()));
    }

    #[cfg(unix)]
    #[test]
    fn private_secret_directory_is_restricted_to_owner() {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
        let dir = tempfile::tempdir().unwrap();
        let secrets = dir.path().join("secrets");
        let mut builder = fs::DirBuilder::new();
        builder.mode(0o777).create(&secrets).unwrap();
        let store = SecretStore::new(dir.path()).unwrap();
        assert_eq!(
            fs::metadata(&store.dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
}

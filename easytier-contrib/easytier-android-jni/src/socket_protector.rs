use std::{io, sync::Arc};

use async_trait::async_trait;
use easytier::socket_protector::{NativeSocketProtector, set_native_socket_protector};
use jni::JNIEnv;
use jni::objects::{GlobalRef, JObject, JValue};

use crate::error;

struct AndroidSocketProtector {
    java_vm: jni::JavaVM,
    callback: GlobalRef,
}

#[async_trait]
impl NativeSocketProtector for AndroidSocketProtector {
    async fn protect(&self, socket_handle: u64) -> io::Result<()> {
        let fd = i32::try_from(socket_handle)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid socket fd"))?;
        if fd < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "negative socket fd",
            ));
        }

        let mut env = self
            .java_vm
            .attach_current_thread()
            .map_err(|e| io::Error::other(format!("failed to attach protect thread: {:?}", e)))?;

        let result = env.call_method(
            self.callback.as_obj(),
            "protect",
            "(I)Z",
            &[JValue::Int(fd)],
        );
        match result {
            Ok(value) => match value.z() {
                Ok(true) => Ok(()),
                Ok(false) => Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("Android VpnService.protect({fd}) returned false"),
                )),
                Err(e) => Err(io::Error::other(format!(
                    "unexpected protect return type: {:?}",
                    e
                ))),
            },
            Err(e) => {
                if env.exception_check().unwrap_or(false) {
                    let _ = env.exception_clear();
                }
                Err(io::Error::other(format!(
                    "failed to invoke Android socket protector: {:?}",
                    e
                )))
            }
        }
    }
}

pub(crate) fn set_socket_protector_jni(env: &mut JNIEnv, protector_obj: JObject) {
    if protector_obj.is_null() {
        set_native_socket_protector(None);
        return;
    }

    let java_vm = match env.get_java_vm() {
        Ok(vm) => vm,
        Err(e) => {
            error::throw_exception(env, &format!("Failed to get JavaVM: {:?}", e));
            return;
        }
    };
    let callback = match env.new_global_ref(&protector_obj) {
        Ok(global_ref) => global_ref,
        Err(e) => {
            error::throw_exception(
                env,
                &format!("Failed to create socket protector global ref: {:?}", e),
            );
            return;
        }
    };

    set_native_socket_protector(Some(Arc::new(AndroidSocketProtector {
        java_vm,
        callback,
    })));
}

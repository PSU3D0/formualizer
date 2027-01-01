use crate::error::IoError;
use crate::traits::{AdapterLoadStats, LoadStrategy, SpreadsheetReader, SpreadsheetWriter};
use formualizer_common::{
    LiteralValue, RangeAddress,
    error::{ExcelError, ExcelErrorKind},
};
use formualizer_eval::engine::RowVisibilitySource;
use formualizer_eval::engine::eval::EvalPlan;
use formualizer_eval::engine::named_range::{NameScope, NamedDefinition};
use parking_lot::RwLock;
#[cfg(feature = "xlsx-recalc")]
use std::collections::HashMap;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[cfg(feature = "xlsx-recalc")]
use crate::cache_recalculate::{
    PreservationState, PreservationStatus, XlsxCellContent, XlsxCellEdit, XlsxRecalculateOptions,
    XlsxRecalculateResult,
};
#[cfg(feature = "xlsx-recalc")]
use crate::xlsx::recalculate::edits::Planned;
#[cfg(feature = "xlsx-recalc")]
use crate::xlsx::recalculate::preserving::{SourceFormula, XlsxPreservingSink, state_error};

#[cfg(feature = "wasm_plugins")]
use wasmparser::{Parser, Payload};

#[cfg(all(feature = "wasm_runtime_wasmtime", not(target_arch = "wasm32")))]
use crate::wasm_runtime_wasmtime::new_wasmtime_runtime;

fn normalize_custom_fn_name(name: &str) -> Result<String, ExcelError> {
    let trimmed = name.trim();
    if trimmed.is_empty() {
        return Err(
            ExcelError::new(ExcelErrorKind::Name).with_message("Function name cannot be empty")
        );
    }
    Ok(trimmed.to_ascii_uppercase())
}

pub const WASM_MANIFEST_SCHEMA_V1: &str = "formualizer.udf.module/v1";
pub const WASM_MANIFEST_SECTION_V1: &str = "formualizer.udf.manifest.v1";
pub const WASM_ABI_VERSION_V1: u32 = 1;
pub const WASM_CODEC_VERSION_V1: u32 = 1;

fn normalize_wasm_module_id(module_id: &str) -> Result<String, ExcelError> {
    let trimmed = module_id.trim();
    if trimmed.is_empty() {
        return Err(
            ExcelError::new(ExcelErrorKind::Value).with_message("WASM module_id cannot be empty")
        );
    }
    Ok(trimmed.to_string())
}

#[cfg(not(target_arch = "wasm32"))]
fn read_wasm_file_bytes(path: &std::path::Path) -> Result<Vec<u8>, ExcelError> {
    std::fs::read(path).map_err(|err| {
        ExcelError::new(ExcelErrorKind::Value).with_message(format!(
            "Failed to read WASM module file {}: {err}",
            path.display()
        ))
    })
}

#[cfg(not(target_arch = "wasm32"))]
fn collect_wasm_files_in_dir(dir: &std::path::Path) -> Result<Vec<std::path::PathBuf>, ExcelError> {
    if !dir.is_dir() {
        return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
            "WASM module directory does not exist or is not a directory: {}",
            dir.display()
        )));
    }

    let mut files = Vec::new();
    let entries = std::fs::read_dir(dir).map_err(|err| {
        ExcelError::new(ExcelErrorKind::Value).with_message(format!(
            "Failed to read WASM module directory {}: {err}",
            dir.display()
        ))
    })?;

    for entry in entries {
        let entry = entry.map_err(|err| {
            ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "Failed to iterate WASM module directory {}: {err}",
                dir.display()
            ))
        })?;

        let path = entry.path();
        if !path.is_file() {
            continue;
        }

        let Some(ext) = path.extension().and_then(|ext| ext.to_str()) else {
            continue;
        };

        if ext.eq_ignore_ascii_case("wasm") {
            files.push(path);
        }
    }

    files.sort();
    Ok(files)
}

fn stable_fn_salt(name: &str) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;
    let mut hash = FNV_OFFSET;
    for b in name.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

fn validate_custom_arity(name: &str, options: &CustomFnOptions) -> Result<(), ExcelError> {
    if let Some(max_args) = options.max_args
        && max_args < options.min_args
    {
        return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
            "Invalid arity for {name}: max_args ({max_args}) < min_args ({})",
            options.min_args
        )));
    }
    Ok(())
}

fn validate_wasm_spec(spec: &WasmFunctionSpec) -> Result<(), ExcelError> {
    if spec.module_id.trim().is_empty() {
        return Err(ExcelError::new(ExcelErrorKind::Value)
            .with_message("WASM function module_id cannot be empty"));
    }
    if spec.export_name.trim().is_empty() {
        return Err(ExcelError::new(ExcelErrorKind::Value)
            .with_message("WASM function export_name cannot be empty"));
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomFnOptions {
    pub min_args: usize,
    pub max_args: Option<usize>,
    pub volatile: bool,
    pub thread_safe: bool,
    pub deterministic: bool,
    pub allow_override_builtin: bool,
}

impl Default for CustomFnOptions {
    fn default() -> Self {
        Self {
            min_args: 0,
            max_args: None,
            volatile: false,
            thread_safe: false,
            deterministic: true,
            allow_override_builtin: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CustomFnInfo {
    pub name: String,
    pub options: CustomFnOptions,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WasmFunctionSpec {
    pub module_id: String,
    pub export_name: String,
    pub codec_version: u32,
    pub runtime_hint: Option<WasmRuntimeHint>,
    pub reserved: BTreeMap<String, String>,
}

impl WasmFunctionSpec {
    pub fn new(
        module_id: impl Into<String>,
        export_name: impl Into<String>,
        codec_version: u32,
    ) -> Self {
        Self {
            module_id: module_id.into(),
            export_name: export_name.into(),
            codec_version,
            runtime_hint: None,
            reserved: BTreeMap::new(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WasmRuntimeHint {
    pub fuel_limit: Option<u64>,
    pub memory_limit_bytes: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WasmModuleInfo {
    pub module_id: String,
    pub version: String,
    pub abi_version: u32,
    pub codec_version: u32,
    pub function_count: usize,
    pub module_size_bytes: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WasmModuleManifest {
    pub schema: String,
    pub module: WasmManifestModule,
    pub functions: Vec<WasmManifestFunction>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WasmManifestModule {
    pub id: String,
    pub version: String,
    pub abi: u32,
    pub codec: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WasmManifestFunction {
    pub id: u32,
    pub name: String,
    #[serde(default)]
    pub aliases: Vec<String>,
    #[serde(rename = "export")]
    pub export_name: String,
    pub min_args: usize,
    #[serde(default)]
    pub max_args: Option<usize>,
    #[serde(default)]
    pub volatile: bool,
    #[serde(default = "default_true")]
    pub deterministic: bool,
    #[serde(default)]
    pub thread_safe: bool,
    #[serde(default)]
    pub params: Vec<WasmManifestParam>,
    #[serde(default)]
    pub returns: Option<WasmManifestReturn>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WasmManifestParam {
    pub name: String,
    #[serde(default)]
    pub kinds: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WasmManifestReturn {
    #[serde(default)]
    pub kinds: Vec<String>,
}

fn default_true() -> bool {
    true
}

pub trait WasmUdfRuntime: Send + Sync {
    fn can_bind_functions(&self) -> bool {
        true
    }

    fn validate_module(
        &self,
        _module_id: &str,
        _wasm_bytes: &[u8],
        _manifest: &WasmModuleManifest,
    ) -> Result<(), ExcelError> {
        Ok(())
    }

    fn unregister_module(&self, _module_id: &str) -> Result<(), ExcelError> {
        Ok(())
    }

    fn invoke(
        &self,
        module_id: &str,
        export_name: &str,
        function_name: &str,
        codec_version: u32,
        args: &[LiteralValue],
        runtime_hint: Option<&WasmRuntimeHint>,
    ) -> Result<LiteralValue, ExcelError>;
}

#[cfg(feature = "wasm_plugins")]
#[derive(Default)]
struct PendingWasmRuntime;

#[cfg(feature = "wasm_plugins")]
impl WasmUdfRuntime for PendingWasmRuntime {
    fn can_bind_functions(&self) -> bool {
        false
    }

    fn invoke(
        &self,
        module_id: &str,
        export_name: &str,
        function_name: &str,
        codec_version: u32,
        _args: &[LiteralValue],
        _runtime_hint: Option<&WasmRuntimeHint>,
    ) -> Result<LiteralValue, ExcelError> {
        Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!(
            "WASM plugin runtime integration is pending for {function_name} (module_id={module_id}, export_name={export_name}, codec_version={codec_version})"
        )))
    }
}

pub fn validate_wasm_manifest(manifest: &WasmModuleManifest) -> Result<(), ExcelError> {
    if manifest.schema != WASM_MANIFEST_SCHEMA_V1 {
        return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
            "Unsupported WASM manifest schema: {}",
            manifest.schema
        )));
    }

    let module_id = normalize_wasm_module_id(&manifest.module.id)?;
    if module_id != manifest.module.id {
        return Err(ExcelError::new(ExcelErrorKind::Value)
            .with_message("WASM manifest module.id must not have leading/trailing whitespace"));
    }

    if manifest.module.version.trim().is_empty() {
        return Err(ExcelError::new(ExcelErrorKind::Value)
            .with_message("WASM manifest module.version cannot be empty"));
    }

    if manifest.module.abi != WASM_ABI_VERSION_V1 {
        return Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!(
            "Unsupported WASM ABI version {} (expected {})",
            manifest.module.abi, WASM_ABI_VERSION_V1
        )));
    }

    if manifest.module.codec != WASM_CODEC_VERSION_V1 {
        return Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!(
            "Unsupported WASM codec version {} (expected {})",
            manifest.module.codec, WASM_CODEC_VERSION_V1
        )));
    }

    if manifest.functions.is_empty() {
        return Err(ExcelError::new(ExcelErrorKind::Value)
            .with_message("WASM manifest must define at least one function"));
    }

    let mut function_ids = BTreeSet::new();
    let mut export_names = BTreeSet::new();
    let mut names_and_aliases = BTreeSet::new();

    for function in &manifest.functions {
        if !function_ids.insert(function.id) {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "Duplicate WASM manifest function id {}",
                function.id
            )));
        }

        if function.export_name.trim().is_empty() {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "WASM function {} has empty export name",
                function.id
            )));
        }

        if !export_names.insert(function.export_name.clone()) {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "Duplicate WASM export name: {}",
                function.export_name
            )));
        }

        let canonical_name = normalize_custom_fn_name(&function.name)?;
        if !names_and_aliases.insert(canonical_name.clone()) {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "Duplicate WASM function name or alias: {}",
                function.name
            )));
        }

        if let Some(max_args) = function.max_args
            && max_args < function.min_args
        {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "Invalid WASM function arity for {}: max_args ({max_args}) < min_args ({})",
                function.name, function.min_args
            )));
        }

        for alias in &function.aliases {
            let canonical_alias = normalize_custom_fn_name(alias)?;
            if !names_and_aliases.insert(canonical_alias.clone()) {
                return Err(ExcelError::new(ExcelErrorKind::Value)
                    .with_message(format!("Duplicate WASM function alias: {alias}")));
            }
        }
    }

    Ok(())
}

#[cfg(feature = "wasm_plugins")]
pub fn parse_wasm_manifest_json(bytes: &[u8]) -> Result<WasmModuleManifest, ExcelError> {
    let manifest = serde_json::from_slice::<WasmModuleManifest>(bytes).map_err(|err| {
        ExcelError::new(ExcelErrorKind::Value)
            .with_message(format!("Failed to parse WASM manifest JSON: {err}"))
    })?;
    validate_wasm_manifest(&manifest)?;
    Ok(manifest)
}

#[cfg(feature = "wasm_plugins")]
pub fn extract_wasm_manifest_json_from_module(wasm_bytes: &[u8]) -> Result<Vec<u8>, ExcelError> {
    let mut found: Option<Vec<u8>> = None;

    for payload in Parser::new(0).parse_all(wasm_bytes) {
        let payload = payload.map_err(|err| {
            ExcelError::new(ExcelErrorKind::Value)
                .with_message(format!("Invalid WASM module bytes: {err}"))
        })?;

        if let Payload::CustomSection(section) = payload
            && section.name() == WASM_MANIFEST_SECTION_V1
        {
            if found.is_some() {
                return Err(ExcelError::new(ExcelErrorKind::Value).with_message(
                    "WASM module has multiple formualizer manifest custom sections",
                ));
            }
            found = Some(section.data().to_vec());
        }
    }

    found.ok_or_else(|| {
        ExcelError::new(ExcelErrorKind::Value).with_message(format!(
            "WASM module is missing required custom section: {WASM_MANIFEST_SECTION_V1}"
        ))
    })
}

#[cfg(feature = "wasm_plugins")]
fn wasm_module_info_from_manifest(
    module_id: String,
    module_size_bytes: usize,
    manifest: &WasmModuleManifest,
) -> WasmModuleInfo {
    WasmModuleInfo {
        module_id,
        version: manifest.module.version.clone(),
        abi_version: manifest.module.abi,
        codec_version: manifest.module.codec,
        function_count: manifest.functions.len(),
        module_size_bytes,
    }
}

#[derive(Clone)]
struct RegisteredWasmModule {
    info: WasmModuleInfo,
    #[allow(dead_code)]
    manifest: WasmModuleManifest,
    wasm_bytes: Arc<Vec<u8>>,
}

#[cfg_attr(not(feature = "wasm_plugins"), derive(Default))]
struct WasmPluginManager {
    modules: BTreeMap<String, RegisteredWasmModule>,
    #[cfg(feature = "wasm_plugins")]
    runtime: Arc<dyn WasmUdfRuntime>,
}

#[cfg(feature = "wasm_plugins")]
impl Default for WasmPluginManager {
    fn default() -> Self {
        Self {
            modules: BTreeMap::new(),
            runtime: Arc::new(PendingWasmRuntime),
        }
    }
}

impl WasmPluginManager {
    #[cfg(feature = "wasm_plugins")]
    fn set_runtime(&mut self, runtime: Arc<dyn WasmUdfRuntime>) {
        self.runtime = runtime;
    }

    #[cfg(feature = "wasm_plugins")]
    fn runtime(&self) -> Arc<dyn WasmUdfRuntime> {
        self.runtime.clone()
    }
    fn list_module_infos(&self) -> Vec<WasmModuleInfo> {
        self.modules
            .values()
            .map(|registered| {
                let mut info = registered.info.clone();
                info.module_size_bytes = registered.wasm_bytes.len();
                info
            })
            .collect()
    }

    #[cfg(feature = "wasm_plugins")]
    fn get(&self, module_id: &str) -> Option<&RegisteredWasmModule> {
        self.modules.get(module_id)
    }

    #[cfg(feature = "wasm_plugins")]
    fn unregister_module(&mut self, module_id: &str) -> Result<(), ExcelError> {
        let Some(registered) = self.modules.remove(module_id) else {
            return Err(ExcelError::new(ExcelErrorKind::Name)
                .with_message(format!("WASM module {module_id} is not registered")));
        };

        if let Err(err) = self.runtime.unregister_module(module_id) {
            self.modules.insert(module_id.to_string(), registered);
            return Err(err);
        }

        Ok(())
    }

    #[cfg(feature = "wasm_plugins")]
    fn register_module_bytes(
        &mut self,
        requested_module_id: &str,
        wasm_bytes: &[u8],
    ) -> Result<WasmModuleInfo, ExcelError> {
        if self.modules.contains_key(requested_module_id) {
            return Err(ExcelError::new(ExcelErrorKind::Name).with_message(format!(
                "WASM module {requested_module_id} is already registered"
            )));
        }

        let manifest_json = extract_wasm_manifest_json_from_module(wasm_bytes)?;
        let manifest = parse_wasm_manifest_json(&manifest_json)?;

        if manifest.module.id != requested_module_id {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "WASM manifest module id mismatch: requested {requested_module_id}, manifest {}",
                manifest.module.id
            )));
        }

        self.runtime
            .validate_module(requested_module_id, wasm_bytes, &manifest)?;

        let info = wasm_module_info_from_manifest(
            requested_module_id.to_string(),
            wasm_bytes.len(),
            &manifest,
        );

        self.modules.insert(
            requested_module_id.to_string(),
            RegisteredWasmModule {
                info: info.clone(),
                manifest,
                wasm_bytes: Arc::new(wasm_bytes.to_vec()),
            },
        );

        Ok(info)
    }
}

pub trait CustomFnHandler: Send + Sync {
    fn call(&self, args: &[LiteralValue]) -> Result<LiteralValue, ExcelError>;

    fn call_batch(&self, _rows: &[Vec<LiteralValue>]) -> Option<Result<LiteralValue, ExcelError>> {
        None
    }
}

impl<F> CustomFnHandler for F
where
    F: Fn(&[LiteralValue]) -> Result<LiteralValue, ExcelError> + Send + Sync,
{
    fn call(&self, args: &[LiteralValue]) -> Result<LiteralValue, ExcelError> {
        (self)(args)
    }
}

#[derive(Clone)]
struct RegisteredCustomFn {
    info: CustomFnInfo,
    function: Arc<dyn formualizer_eval::function::Function>,
}

type CustomFnRegistry = BTreeMap<String, RegisteredCustomFn>;

struct WorkbookCustomFunction {
    canonical_name: String,
    options: CustomFnOptions,
    handler: Arc<dyn CustomFnHandler>,
}

impl WorkbookCustomFunction {
    fn new(name: String, options: CustomFnOptions, handler: Arc<dyn CustomFnHandler>) -> Self {
        Self {
            canonical_name: name,
            options,
            handler,
        }
    }

    fn validate_arity(&self, provided: usize) -> Result<(), ExcelError> {
        if provided < self.options.min_args {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "{} expects at least {} argument(s), got {}",
                self.canonical_name, self.options.min_args, provided
            )));
        }
        if let Some(max) = self.options.max_args
            && provided > max
        {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "{} expects at most {} argument(s), got {}",
                self.canonical_name, max, provided
            )));
        }
        Ok(())
    }

    fn materialize_arg<'a, 'b>(
        arg: &formualizer_eval::traits::ArgumentHandle<'a, 'b>,
    ) -> Result<LiteralValue, ExcelError> {
        match arg.value_or_range()? {
            formualizer_eval::traits::EvaluatedArg::LiteralValue(v) => Ok(v.into_owned()),
            formualizer_eval::traits::EvaluatedArg::Range(r) => Ok(unwrap_scalar_array(
                LiteralValue::Array(r.materialise().into_owned()),
            )),
        }
    }
}

impl formualizer_eval::function::Function for WorkbookCustomFunction {
    fn caps(&self) -> formualizer_eval::function::FnCaps {
        let mut caps = formualizer_eval::function::FnCaps::empty();
        if self.options.volatile {
            caps |= formualizer_eval::function::FnCaps::VOLATILE;
        } else if self.options.deterministic {
            caps |= formualizer_eval::function::FnCaps::PURE;
        }
        caps
    }

    fn name(&self) -> &'static str {
        "__WORKBOOK_CUSTOM__"
    }

    fn function_salt(&self) -> u64 {
        stable_fn_salt(&self.canonical_name)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [formualizer_eval::traits::ArgumentHandle<'a, 'b>],
        _ctx: &dyn formualizer_eval::traits::FunctionContext<'b>,
    ) -> Result<formualizer_eval::traits::CalcValue<'b>, ExcelError> {
        self.validate_arity(args.len())?;

        let mut materialized = Vec::with_capacity(args.len());
        for arg in args {
            materialized.push(Self::materialize_arg(arg)?);
        }

        let callback_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.handler.call(&materialized)
        }));

        match callback_result {
            Ok(Ok(value)) => Ok(formualizer_eval::traits::CalcValue::Scalar(
                unwrap_scalar_array(value),
            )),
            Ok(Err(err)) => Err(err),
            Err(payload) => {
                _ctx.report_unavailable_operation(
                    formualizer_eval::operation_diagnostics::UnavailableOperation::FunctionPanicked {
                        name: self.canonical_name.clone(),
                    },
                );
                Err(ExcelError::from_function_panic(
                    &self.canonical_name,
                    &*payload,
                ))
            }
        }
    }
}

// Excel treats single-cell references and 1x1 ranges as scalars. Unwrap
// any 1x1 LiteralValue::Array so custom-function arg and return paths
// match that convention; multi-cell arrays pass through unchanged.
fn unwrap_scalar_array(value: LiteralValue) -> LiteralValue {
    match value {
        LiteralValue::Array(ref rows) if rows.len() == 1 && rows[0].len() == 1 => {
            if let LiteralValue::Array(mut rows) = value {
                rows.remove(0).remove(0)
            } else {
                unreachable!()
            }
        }
        other => other,
    }
}

#[cfg(feature = "wasm_plugins")]
struct WorkbookWasmFunction {
    canonical_name: String,
    options: CustomFnOptions,
    module_id: String,
    export_name: String,
    codec_version: u32,
    runtime_hint: Option<WasmRuntimeHint>,
    runtime: Arc<dyn WasmUdfRuntime>,
}

#[cfg(feature = "wasm_plugins")]
impl WorkbookWasmFunction {
    fn validate_arity(&self, provided: usize) -> Result<(), ExcelError> {
        if provided < self.options.min_args {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "{} expects at least {} argument(s), got {}",
                self.canonical_name, self.options.min_args, provided
            )));
        }
        if let Some(max) = self.options.max_args
            && provided > max
        {
            return Err(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "{} expects at most {} argument(s), got {}",
                self.canonical_name, max, provided
            )));
        }
        Ok(())
    }
}

#[cfg(feature = "wasm_plugins")]
impl formualizer_eval::function::Function for WorkbookWasmFunction {
    fn caps(&self) -> formualizer_eval::function::FnCaps {
        let mut caps = formualizer_eval::function::FnCaps::empty();
        if self.options.volatile {
            caps |= formualizer_eval::function::FnCaps::VOLATILE;
        } else if self.options.deterministic {
            caps |= formualizer_eval::function::FnCaps::PURE;
        }
        caps
    }

    fn name(&self) -> &'static str {
        "__WORKBOOK_WASM__"
    }

    fn function_salt(&self) -> u64 {
        stable_fn_salt(&self.canonical_name)
    }

    fn eval<'a, 'b, 'c>(
        &self,
        args: &'c [formualizer_eval::traits::ArgumentHandle<'a, 'b>],
        _ctx: &dyn formualizer_eval::traits::FunctionContext<'b>,
    ) -> Result<formualizer_eval::traits::CalcValue<'b>, ExcelError> {
        self.validate_arity(args.len())?;

        let mut materialized = Vec::with_capacity(args.len());
        for arg in args {
            materialized.push(WorkbookCustomFunction::materialize_arg(arg)?);
        }

        let runtime_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            self.runtime.invoke(
                &self.module_id,
                &self.export_name,
                &self.canonical_name,
                self.codec_version,
                &materialized,
                self.runtime_hint.as_ref(),
            )
        }));

        match runtime_result {
            Ok(Ok(value)) => Ok(formualizer_eval::traits::CalcValue::Scalar(
                unwrap_scalar_array(value),
            )),
            Ok(Err(err)) => Err(err),
            Err(payload) => {
                _ctx.report_unavailable_operation(
                    formualizer_eval::operation_diagnostics::UnavailableOperation::FunctionPanicked {
                        name: self.canonical_name.clone(),
                    },
                );
                Err(ExcelError::from_function_panic(
                    &self.canonical_name,
                    &*payload,
                ))
            }
        }
    }
}

/// Minimal resolver for engine-backed workbook (cells/ranges via graph/arrow; functions via registry).
#[derive(Clone)]
pub struct WBResolver {
    custom_functions: Arc<RwLock<CustomFnRegistry>>,
    custom_function_revision: Arc<std::sync::atomic::AtomicU64>,
    /// Cached external link values served as engine sources.
    #[cfg(feature = "xlsx-recalc")]
    external: Option<Arc<crate::cached_external_links::ExternalValues>>,
}

impl Default for WBResolver {
    fn default() -> Self {
        Self {
            custom_functions: Arc::new(RwLock::new(BTreeMap::new())),
            custom_function_revision: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            #[cfg(feature = "xlsx-recalc")]
            external: None,
        }
    }
}

impl WBResolver {
    fn new(
        custom_functions: Arc<RwLock<CustomFnRegistry>>,
        custom_function_revision: Arc<std::sync::atomic::AtomicU64>,
    ) -> Self {
        Self {
            custom_functions,
            custom_function_revision,
            #[cfg(feature = "xlsx-recalc")]
            external: None,
        }
    }

    fn local_function(
        &self,
        ns: &str,
        name: &str,
    ) -> Option<Arc<dyn formualizer_eval::function::Function>> {
        if !ns.is_empty() {
            return None;
        }
        let registry = self.custom_functions.read();
        if registry.is_empty() {
            return None;
        }
        registry
            .get(&name.to_ascii_uppercase())
            .map(|local| local.function.clone())
    }

    /// This resolver, also serving cached external link values.
    #[cfg(feature = "xlsx-recalc")]
    pub(crate) fn with_external_values(
        self,
        values: Arc<crate::cached_external_links::ExternalValues>,
    ) -> Self {
        Self {
            external: Some(values),
            ..self
        }
    }
}

impl formualizer_eval::traits::ReferenceResolver for WBResolver {
    fn resolve_cell_reference(
        &self,
        _sheet: Option<&str>,
        _row: u32,
        _col: u32,
    ) -> Result<LiteralValue, formualizer_common::error::ExcelError> {
        Err(formualizer_common::error::ExcelError::from(
            formualizer_common::error::ExcelErrorKind::NImpl,
        ))
    }
}
impl formualizer_eval::traits::RangeResolver for WBResolver {
    fn resolve_range_reference(
        &self,
        _sheet: Option<&str>,
        _sr: Option<u32>,
        _sc: Option<u32>,
        _er: Option<u32>,
        _ec: Option<u32>,
    ) -> Result<Box<dyn formualizer_eval::traits::Range>, formualizer_common::error::ExcelError>
    {
        Err(formualizer_common::error::ExcelError::from(
            formualizer_common::error::ExcelErrorKind::NImpl,
        ))
    }
}
impl formualizer_eval::traits::NamedRangeResolver for WBResolver {
    fn resolve_named_range_reference(
        &self,
        _name: &str,
    ) -> Result<Vec<Vec<LiteralValue>>, formualizer_common::error::ExcelError> {
        // A linked workbook's name holding a range (`[1]!Sales`) reads its
        // cached cells; scalar ones resolve as engine source scalars.
        #[cfg(feature = "xlsx-recalc")]
        if let Some(grid) = self
            .external
            .as_ref()
            .and_then(|values| values.range(_name))
        {
            use formualizer_eval::traits::Range;
            return Ok(grid.materialise().into_owned());
        }
        Err(ExcelError::new(ExcelErrorKind::Name)
            .with_message(format!("Undefined name: {}", _name)))
    }
}
impl formualizer_eval::traits::TableResolver for WBResolver {
    fn resolve_table_reference(
        &self,
        _tref: &formualizer_parse::parser::TableReference,
    ) -> Result<Box<dyn formualizer_eval::traits::Table>, formualizer_common::error::ExcelError>
    {
        Err(formualizer_common::error::ExcelError::from(
            formualizer_common::error::ExcelErrorKind::NImpl,
        ))
    }
}
impl formualizer_eval::traits::SourceResolver for WBResolver {
    #[cfg(feature = "xlsx-recalc")]
    fn resolve_source_scalar(&self, name: &str) -> Result<LiteralValue, ExcelError> {
        self.external
            .as_ref()
            .and_then(|values| values.scalar(name))
            .cloned()
            .ok_or_else(|| {
                ExcelError::new(ExcelErrorKind::NImpl)
                    .with_message(format!("Source scalar not supported: {name}"))
            })
    }

    #[cfg(feature = "xlsx-recalc")]
    fn resolve_source_table(
        &self,
        name: &str,
    ) -> Result<Box<dyn formualizer_eval::traits::Table>, ExcelError> {
        self.external
            .as_ref()
            .and_then(|values| values.range(name))
            .map(|grid| {
                Box::new(crate::cached_external_links::CachedRange(grid.clone()))
                    as Box<dyn formualizer_eval::traits::Table>
            })
            .ok_or_else(|| {
                ExcelError::new(ExcelErrorKind::NImpl)
                    .with_message(format!("Source table not supported: {name}"))
            })
    }
}
impl formualizer_eval::traits::FunctionProvider for WBResolver {
    fn planning_semantic_revision(&self) -> Option<u64> {
        Some(
            self.custom_function_revision
                .load(std::sync::atomic::Ordering::Acquire),
        )
    }

    fn get_function(
        &self,
        ns: &str,
        name: &str,
    ) -> Option<std::sync::Arc<dyn formualizer_eval::function::Function>> {
        self.local_function(ns, name)
            .or_else(|| formualizer_eval::function_registry::get(ns, name))
    }

    fn get_function_for_planning(
        &self,
        ns: &str,
        name: &str,
    ) -> Option<std::sync::Arc<dyn formualizer_eval::function::Function>> {
        self.local_function(ns, name)
            .or_else(|| formualizer_eval::function_registry::get_for_planning(ns, name))
    }
}
impl formualizer_eval::traits::Resolver for WBResolver {}
impl formualizer_eval::traits::EvaluationContext for WBResolver {}

#[cfg(test)]
mod spill_history_tests;

/// Incremental index of spill snapshots in the open outer action. Ordinary
/// history events are visited once; snapshot cells are indexed once per clear.
#[derive(Default)]
struct SpillActionHistory {
    next_seq: u64,
    spill_clear_revision: u64,
    cells: std::collections::HashSet<formualizer_eval::reference::CellRef>,
    #[cfg(test)]
    events_inspected: usize,
}

struct WorkbookDeferredDirtyGuard<'a> {
    wb: *mut Workbook,
    _marker: std::marker::PhantomData<&'a mut Workbook>,
}

impl Drop for WorkbookDeferredDirtyGuard<'_> {
    fn drop(&mut self) {
        // Safety: created from a unique `&mut Workbook` borrow for the duration
        // of the enclosing call and dropped after any inner reborrow ends.
        // Skip if poisoned during rollback to avoid double-panicking on unwind.
        unsafe {
            let engine = &mut (&mut *self.wb).engine;
            if !engine.is_poisoned() {
                engine.end_deferred_dirty();
            }
        }
    }
}

/// Engine-backed workbook facade.
pub struct Workbook {
    engine: formualizer_eval::engine::Engine<WBResolver>,
    custom_functions: Arc<RwLock<CustomFnRegistry>>,
    custom_function_revision: Arc<std::sync::atomic::AtomicU64>,
    wasm_plugins: WasmPluginManager,
    enable_changelog: bool,
    log: formualizer_eval::engine::ChangeLog,
    spill_action_history: SpillActionHistory,
    undo: formualizer_eval::engine::graph::editor::undo_engine::UndoEngine,
    /// Workbook-level `<calcPr>` settings parsed at load (spec §9). The
    /// `iterate*` attributes are authoritative on the live engine config, but
    /// `calcMode`/`fullCalcOnLoad` are round-trip-only and have no engine home;
    /// we stash them here so the XLSX write path can re-emit them untouched.
    /// `None` when the workbook was not loaded from an XLSX with a `<calcPr>`.
    calc_settings: Option<crate::traits::CalcSettings>,
    name_import_diagnostics: Vec<crate::traits::NameImportDiagnostic>,
    sheet_import_diagnostics: Vec<crate::traits::SheetImportDiagnostic>,
    #[cfg(feature = "xlsx-recalc")]
    cached_external_link_indices: Vec<usize>,
    #[cfg(feature = "xlsx-recalc")]
    refused_external_formulas: HashMap<(String, u32, u32), String>,
    /// The source package this workbook was opened from with
    /// [`Workbook::open_preserving`], and the edits made on top of it.
    #[cfg(feature = "xlsx-recalc")]
    preserving: Option<Box<XlsxPreservingSink<'static>>>,
}

trait WorkbookActionOps {
    /// The engine inside the action, with the action's edits so far.
    #[cfg(feature = "xlsx-recalc")]
    fn engine(&self) -> &formualizer_eval::engine::Engine<WBResolver>;

    fn resize_table_body(
        &mut self,
        name: &str,
        new_end_row: u32,
        empty_body: bool,
    ) -> Result<formualizer_eval::engine::TableMetadata, IoError>;

    fn set_value(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        value: LiteralValue,
    ) -> Result<(), IoError>;

    fn set_formula(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        formula: &str,
    ) -> Result<(), IoError>;

    fn set_values(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        rows: &[Vec<LiteralValue>],
    ) -> Result<(), IoError>;

    fn write_range(
        &mut self,
        sheet: &str,
        start: (u32, u32),
        cells: BTreeMap<(u32, u32), crate::traits::CellData>,
    ) -> Result<(), IoError>;

    fn set_row_hidden(&mut self, sheet: &str, row: u32, hidden: bool) -> Result<(), IoError>;

    fn set_rows_hidden(
        &mut self,
        sheet: &str,
        start_row: u32,
        end_row: u32,
        hidden: bool,
    ) -> Result<(), IoError>;
}

/// `rows` as the cells will store them: a borrow when every number is finite
/// (one `is_finite` per number), otherwise a copy with non-finite numbers as
/// `#NUM!` (see `LiteralValue::finite_or_num_error`).
fn finite_rows(rows: &[Vec<LiteralValue>]) -> std::borrow::Cow<'_, [Vec<LiteralValue>]> {
    let non_finite = |v: &LiteralValue| matches!(v, LiteralValue::Number(n) if !n.is_finite());
    if rows.iter().flatten().any(non_finite) {
        std::borrow::Cow::Owned(
            rows.iter()
                .map(|row| {
                    row.iter()
                        .cloned()
                        .map(LiteralValue::finite_or_num_error)
                        .collect()
                })
                .collect(),
        )
    } else {
        std::borrow::Cow::Borrowed(rows)
    }
}

/// Stores non-finite numbers in a `write_range` batch as `#NUM!`.
fn finite_cell_values(cells: &mut BTreeMap<(u32, u32), crate::traits::CellData>) {
    for cell in cells.values_mut() {
        if let Some(value) = cell.value.take() {
            cell.value = Some(value.finite_or_num_error());
        }
    }
}

/// Cached external workbook sheets (`[N]Sheet`) are read-only snapshots of
/// linked workbooks and must not be mutated through any cell write path.
fn reject_cached_external_sheet(sheet: &str) -> Result<(), IoError> {
    if sheet
        .strip_prefix('[')
        .and_then(|s| s.split_once(']'))
        .is_some_and(|(index, _)| !index.is_empty() && index.bytes().all(|c| c.is_ascii_digit()))
    {
        return Err(IoError::Engine(
            ExcelError::new(ExcelErrorKind::Ref)
                .with_message("Cached external workbook values are read-only"),
        ));
    }
    Ok(())
}

/// Validate a 1-based Excel cell coordinate (`1..=1_048_576`, `1..=16_384`),
/// routing through `RelativeCoord::try_new` so row/col `0` and out-of-grid
/// coordinates return `Err(IoError)` instead of panicking or mapping `0` to `A1`.
fn validate_excel_coord(
    sheet: &str,
    row: u32,
    col: u32,
) -> Result<formualizer_eval::reference::Coord, IoError> {
    let row0 = row.checked_sub(1).ok_or_else(|| {
        IoError::Engine(ExcelError::new(ExcelErrorKind::Ref).with_message(format!(
            "Invalid 1-based cell coordinate {sheet}!R{row}C{col}: row must be in 1..=1048576"
        )))
    })?;
    let col0 = col.checked_sub(1).ok_or_else(|| {
        IoError::Engine(ExcelError::new(ExcelErrorKind::Ref).with_message(format!(
            "Invalid 1-based cell coordinate {sheet}!R{row}C{col}: col must be in 1..=16384"
        )))
    })?;
    formualizer_common::RelativeCoord::try_new(row0, col0, true, true)
        .map(|rc| {
            formualizer_eval::reference::Coord::new(rc.row(), rc.col(), rc.row_abs(), rc.col_abs())
        })
        .map_err(|err| {
            IoError::Engine(ExcelError::new(ExcelErrorKind::Ref).with_message(format!(
                "Cell coordinate {sheet}!R{row}C{col} is out of bounds: {err}"
            )))
        })
}

/// Validate a 1-based batch anchor and the actual written extent (ignoring
/// trailing empty rows, which write no cells).
fn validate_excel_block<T>(
    sheet: &str,
    start_row: u32,
    start_col: u32,
    rows: &[Vec<T>],
) -> Result<(), IoError> {
    validate_excel_coord(sheet, start_row, start_col)?;
    let width = rows.iter().map(Vec::len).max().unwrap_or(0);
    if let Some(last_row_idx) = rows.iter().rposition(|r| !r.is_empty())
        && width > 0
    {
        let row_offset = u32::try_from(last_row_idx).map_err(|_| {
            IoError::Engine(ExcelError::new(ExcelErrorKind::Ref).with_message(format!(
                "Batch row extent at {sheet}!R{start_row}C{start_col} overflows grid bounds"
            )))
        })?;
        let col_offset = u32::try_from(width - 1).map_err(|_| {
            IoError::Engine(ExcelError::new(ExcelErrorKind::Ref).with_message(format!(
                "Batch column extent at {sheet}!R{start_row}C{start_col} overflows grid bounds"
            )))
        })?;
        let end_row = start_row.checked_add(row_offset).ok_or_else(|| {
            IoError::Engine(ExcelError::new(ExcelErrorKind::Ref).with_message(format!(
                "Batch row extent at {sheet}!R{start_row}C{start_col} overflows grid bounds"
            )))
        })?;
        let end_col = start_col.checked_add(col_offset).ok_or_else(|| {
            IoError::Engine(ExcelError::new(ExcelErrorKind::Ref).with_message(format!(
                "Batch column extent at {sheet}!R{start_row}C{start_col} overflows grid bounds"
            )))
        })?;
        validate_excel_coord(sheet, end_row, end_col)?;
    }
    Ok(())
}

const MAX_SAFE_F64_INT: i64 = 1_i64 << 53;

#[inline]
fn bitmap_is_valid(validity: Option<&[u8]>, idx: usize) -> bool {
    match validity {
        None => true,
        Some(bits) => ((bits[idx >> 3] >> (idx & 7)) & 1) != 0,
    }
}

fn check_validity_len(validity: Option<&[u8]>, len: usize, col_idx: usize) -> Result<(), IoError> {
    if let Some(bits) = validity {
        let needed = len.div_ceil(8);
        if bits.len() < needed {
            return Err(IoError::Engine(
                ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                    "Column {col_idx}: validity bitmap has {} bytes, expected at least {needed} for {len} rows",
                    bits.len()
                )),
            ));
        }
    }
    Ok(())
}

fn check_utf8_offsets_for_logged(
    bytes: &[u8],
    offsets: &[u32],
    validity: Option<&[u8]>,
    context: &str,
) -> Result<(), IoError> {
    if offsets.is_empty() {
        return Ok(());
    }
    let mut prev = offsets[0] as usize;
    if prev > bytes.len() {
        return Err(IoError::Engine(
            ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "{context}: initial UTF-8 offset {prev} exceeds byte buffer length {}",
                bytes.len()
            )),
        ));
    }
    for (i, &raw_end) in offsets[1..].iter().enumerate() {
        let end = raw_end as usize;
        if end < prev {
            return Err(IoError::Engine(
                ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                    "{context}: non-monotonic UTF-8 offsets at index {i} ({prev} -> {end})"
                )),
            ));
        }
        if end > bytes.len() {
            return Err(IoError::Engine(
                ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                    "{context}: UTF-8 offset {end} at index {i} exceeds byte buffer length {}",
                    bytes.len()
                )),
            ));
        }
        if bitmap_is_valid(validity, i) && std::str::from_utf8(&bytes[prev..end]).is_err() {
            return Err(IoError::Engine(
                ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                    "{context}: invalid UTF-8 string bytes at index {i}"
                )),
            ));
        }
        prev = end;
    }
    Ok(())
}

fn decode_wire_cell_to_literal(
    raw_tag: u8,
    num: f64,
    text_bytes: &[u8],
    text_offsets: &[u32],
    date_system: formualizer_eval::engine::DateSystem,
    context: &str,
    idx: usize,
) -> Result<(LiteralValue, Option<crate::FormatId>), IoError> {
    let tag = crate::BulkCellTag::try_from(raw_tag).map_err(|e| {
        IoError::Engine(ExcelError::new(e.kind).with_message(format!(
            "{context} at index {idx}: {}",
            e.message().unwrap_or_default()
        )))
    })?;
    let string_count = text_offsets.len().saturating_sub(1);
    match tag {
        crate::BulkCellTag::Empty => Ok((LiteralValue::Empty, None)),
        crate::BulkCellTag::Number => {
            if num.is_finite() {
                Ok((LiteralValue::Number(num), None))
            } else {
                Ok((
                    LiteralValue::Error(ExcelError::new(ExcelErrorKind::Num)),
                    None,
                ))
            }
        }
        crate::BulkCellTag::Boolean => {
            if !(num == 0.0 || num == 1.0) {
                return Err(IoError::Engine(
                    ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                        "{context}: invalid boolean payload {num} at index {idx} (expected 0.0 or 1.0)"
                    )),
                ));
            }
            Ok((LiteralValue::Boolean(num != 0.0), None))
        }
        crate::BulkCellTag::Text => {
            if !num.is_finite()
                || num < 0.0
                || num.fract() != 0.0
                || num > (MAX_SAFE_F64_INT as f64)
                || (num as usize) >= string_count
            {
                return Err(IoError::Engine(
                    ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                        "{context}: string table index {num} at index {idx} out of bounds (table len {string_count})"
                    )),
                ));
            }
            let si = num as usize;
            let s0 = text_offsets[si] as usize;
            let s1 = text_offsets[si + 1] as usize;
            let s = std::str::from_utf8(&text_bytes[s0..s1]).map_err(|_| {
                IoError::Engine(ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                    "{context}: invalid UTF-8 string bytes at index {idx}"
                )))
            })?;
            Ok((LiteralValue::Text(s.to_string()), None))
        }
        crate::BulkCellTag::Error => {
            if !num.is_finite() || num.fract() != 0.0 || !(1.0..=13.0).contains(&num) {
                return Err(IoError::Engine(
                    ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                        "{context}: invalid Excel error code {num} at index {idx} (expected 1..=13)"
                    )),
                ));
            }
            let kind = formualizer_eval::arrow_store::unmap_error_code(num as u8);
            Ok((LiteralValue::Error(ExcelError::new(kind)), None))
        }
        crate::BulkCellTag::DateTime => {
            if !num.is_finite() {
                return Ok((
                    LiteralValue::Error(ExcelError::new(ExcelErrorKind::Num)),
                    None,
                ));
            }
            let val = formualizer_common::try_serial_to_datetime_subsec_for(date_system, num)
                .map(LiteralValue::DateTime)
                .unwrap_or(LiteralValue::Number(num));
            Ok((val, Some(crate::FormatId::DATETIME)))
        }
        crate::BulkCellTag::Duration => {
            if !num.is_finite() {
                return Ok((
                    LiteralValue::Error(ExcelError::new(ExcelErrorKind::Num)),
                    None,
                ));
            }
            let val = formualizer_common::days_fraction_to_duration(num)
                .map(LiteralValue::Duration)
                .unwrap_or(LiteralValue::Number(num));
            Ok((val, Some(crate::FormatId::DURATION)))
        }
        crate::BulkCellTag::Date => {
            if !num.is_finite() {
                return Ok((
                    LiteralValue::Error(ExcelError::new(ExcelErrorKind::Num)),
                    None,
                ));
            }
            let val = if num.fract() == 0.0 {
                formualizer_common::try_serial_to_date_for(date_system, num)
                    .map(LiteralValue::Date)
                    .unwrap_or(LiteralValue::Number(num))
            } else {
                formualizer_common::try_serial_to_datetime_subsec_for(date_system, num)
                    .map(LiteralValue::DateTime)
                    .unwrap_or(LiteralValue::Number(num))
            };
            Ok((val, Some(crate::FormatId::DATE)))
        }
        crate::BulkCellTag::Time => {
            if !num.is_finite() {
                return Ok((
                    LiteralValue::Error(ExcelError::new(ExcelErrorKind::Num)),
                    None,
                ));
            }
            let val = if (0.0..1.0).contains(&num) {
                formualizer_common::fraction_to_time(num)
                    .map(LiteralValue::Time)
                    .unwrap_or(LiteralValue::Number(num))
            } else {
                formualizer_common::days_fraction_to_duration(num)
                    .map(LiteralValue::Duration)
                    .unwrap_or(LiteralValue::Number(num))
            };
            Ok((val, Some(crate::FormatId::TIME)))
        }
    }
}

type LoggedBulkItem = (u32, u32, LiteralValue, Option<crate::FormatId>);

fn decode_serial_for_logged_path(
    serial: f64,
    format: crate::FormatId,
    class: Option<formualizer_common::numfmt::FormatClass>,
    date_system: formualizer_eval::engine::DateSystem,
) -> (LiteralValue, Option<crate::FormatId>) {
    use formualizer_common::numfmt::FormatClass;
    match class {
        Some(FormatClass::Date) => {
            let val = if serial.fract() == 0.0 {
                formualizer_common::try_serial_to_date_for(date_system, serial)
                    .map(LiteralValue::Date)
                    .unwrap_or(LiteralValue::Number(serial))
            } else {
                formualizer_common::try_serial_to_datetime_subsec_for(date_system, serial)
                    .map(LiteralValue::DateTime)
                    .unwrap_or(LiteralValue::Number(serial))
            };
            (val, None)
        }
        Some(FormatClass::DateTime) => {
            let val = formualizer_common::try_serial_to_datetime_subsec_for(date_system, serial)
                .map(LiteralValue::DateTime)
                .unwrap_or(LiteralValue::Number(serial));
            (val, None)
        }
        Some(FormatClass::Time) if (0.0..1.0).contains(&serial) => {
            let val = formualizer_common::fraction_to_time(serial)
                .map(LiteralValue::Time)
                .unwrap_or(LiteralValue::Number(serial));
            (val, None)
        }
        Some(FormatClass::Time | FormatClass::Duration) => {
            let val = formualizer_common::days_fraction_to_duration(serial)
                .map(LiteralValue::Duration)
                .unwrap_or(LiteralValue::Number(serial));
            (val, None)
        }
        _ => {
            // Custom non-temporal formats are applied via the side-channel overlay
            // format and are not journaled across undo/redo.
            let fmt = (format != crate::FormatId::GENERAL).then_some(format);
            (LiteralValue::Number(serial), fmt)
        }
    }
}

fn decode_columns_for_logged_path(
    start_row: u32,
    start_col: u32,
    columns: &[crate::ColumnData<'_>],
    date_system: formualizer_eval::engine::DateSystem,
    format_class: impl Fn(crate::FormatId) -> Option<formualizer_common::numfmt::FormatClass>,
) -> Result<Vec<LoggedBulkItem>, IoError> {
    let nrows = columns.first().map_or(0, crate::ColumnData::len);
    let mut out = Vec::with_capacity(nrows.saturating_mul(columns.len()));
    for (ci, col) in columns.iter().enumerate() {
        let abs_col = start_col + ci as u32;
        match col {
            crate::ColumnData::Float64 { values, validity } => {
                check_validity_len(*validity, values.len(), ci)?;
                for (ri, &v) in values.iter().enumerate() {
                    let lit = if bitmap_is_valid(*validity, ri) {
                        LiteralValue::Number(v).finite_or_num_error()
                    } else {
                        LiteralValue::Empty
                    };
                    out.push((start_row + ri as u32, abs_col, lit, None));
                }
            }
            crate::ColumnData::Int64 { values, validity } => {
                check_validity_len(*validity, values.len(), ci)?;
                for (ri, &v) in values.iter().enumerate() {
                    if bitmap_is_valid(*validity, ri) {
                        if !(-MAX_SAFE_F64_INT..=MAX_SAFE_F64_INT).contains(&v) {
                            return Err(IoError::Engine(
                                ExcelError::new(ExcelErrorKind::Num).with_message(format!(
                                    "Column {ci} row {ri}: 64-bit integer {v} exceeds exact f64 range (±2^53); cast explicitly to text or float"
                                )),
                            ));
                        }
                        out.push((
                            start_row + ri as u32,
                            abs_col,
                            LiteralValue::Number(v as f64),
                            None,
                        ));
                    } else {
                        out.push((start_row + ri as u32, abs_col, LiteralValue::Empty, None));
                    }
                }
            }
            crate::ColumnData::Boolean { values, validity } => {
                check_validity_len(*validity, values.len(), ci)?;
                for (ri, &b) in values.iter().enumerate() {
                    let lit = if bitmap_is_valid(*validity, ri) {
                        LiteralValue::Boolean(b)
                    } else {
                        LiteralValue::Empty
                    };
                    out.push((start_row + ri as u32, abs_col, lit, None));
                }
            }
            crate::ColumnData::Utf8 {
                bytes,
                offsets,
                validity,
            } => {
                check_validity_len(*validity, offsets.len().saturating_sub(1), ci)?;
                check_utf8_offsets_for_logged(bytes, offsets, *validity, &format!("Column {ci}"))?;
                for ri in 0..nrows {
                    let lit = if bitmap_is_valid(*validity, ri) {
                        let s0 = offsets[ri] as usize;
                        let s1 = offsets[ri + 1] as usize;
                        let s = std::str::from_utf8(&bytes[s0..s1]).unwrap();
                        LiteralValue::Text(s.to_string())
                    } else {
                        LiteralValue::Empty
                    };
                    out.push((start_row + ri as u32, abs_col, lit, None));
                }
            }
            crate::ColumnData::Serial {
                values,
                format,
                validity,
            } => {
                check_validity_len(*validity, values.len(), ci)?;
                let class = format_class(*format);
                for (ri, &v) in values.iter().enumerate() {
                    if !bitmap_is_valid(*validity, ri) {
                        out.push((start_row + ri as u32, abs_col, LiteralValue::Empty, None));
                    } else if !v.is_finite() {
                        out.push((
                            start_row + ri as u32,
                            abs_col,
                            LiteralValue::Error(ExcelError::new(ExcelErrorKind::Num)),
                            None,
                        ));
                    } else {
                        let (lit, fmt) =
                            decode_serial_for_logged_path(v, *format, class.clone(), date_system);
                        out.push((start_row + ri as u32, abs_col, lit, fmt));
                    }
                }
            }
            crate::ColumnData::Null { len } => {
                for ri in 0..*len {
                    out.push((start_row + ri as u32, abs_col, LiteralValue::Empty, None));
                }
            }
            crate::ColumnData::Mixed(block) => {
                let ctx = format!("Column {ci}");
                if block.tags.len() != block.numbers.len() {
                    return Err(IoError::Engine(
                        ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                            "{ctx}: tags length ({}) does not match numbers length ({})",
                            block.tags.len(),
                            block.numbers.len()
                        )),
                    ));
                }
                check_utf8_offsets_for_logged(block.text_bytes, block.text_offsets, None, &ctx)?;
                for ri in 0..nrows {
                    let (lit, fmt) = decode_wire_cell_to_literal(
                        block.tags[ri],
                        block.numbers[ri],
                        block.text_bytes,
                        block.text_offsets,
                        date_system,
                        &ctx,
                        ri,
                    )?;
                    out.push((start_row + ri as u32, abs_col, lit, fmt));
                }
            }
        }
    }
    Ok(out)
}

fn decode_batch_for_logged_path(
    batch: &crate::CellBatch<'_>,
    date_system: formualizer_eval::engine::DateSystem,
) -> Result<Vec<LoggedBulkItem>, IoError> {
    if batch.tags.len() != batch.numbers.len() || batch.tags.len() != batch.rows.len() {
        return Err(IoError::Engine(
            ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                "CellBatch: mismatched slice lengths (rows={}, tags={}, numbers={})",
                batch.rows.len(),
                batch.tags.len(),
                batch.numbers.len()
            )),
        ));
    }
    check_utf8_offsets_for_logged(batch.text_bytes, batch.text_offsets, None, "CellBatch")?;
    let mut out = Vec::with_capacity(batch.len());
    for i in 0..batch.len() {
        let (lit, fmt) = decode_wire_cell_to_literal(
            batch.tags[i],
            batch.numbers[i],
            batch.text_bytes,
            batch.text_offsets,
            date_system,
            "CellBatch",
            i,
        )?;
        out.push((batch.rows[i], batch.cols[i], lit, fmt));
    }
    Ok(out)
}

fn editor_error(error: formualizer_eval::engine::EditorError) -> IoError {
    match error {
        formualizer_eval::engine::EditorError::Excel(excel) => IoError::Engine(excel),
        other => IoError::from_backend("editor", other),
    }
}

/// The `WorkbookAction` operations on an open engine transaction.
struct TxOps<'a, 'e> {
    tx: &'a mut formualizer_eval::engine::EngineAction<'e, WBResolver>,
}
impl WorkbookActionOps for TxOps<'_, '_> {
    #[cfg(feature = "xlsx-recalc")]
    fn engine(&self) -> &formualizer_eval::engine::Engine<WBResolver> {
        self.tx.engine()
    }

    fn resize_table_body(
        &mut self,
        name: &str,
        new_end_row: u32,
        empty_body: bool,
    ) -> Result<formualizer_eval::engine::TableMetadata, IoError> {
        self.tx
            .resize_table_body(name, new_end_row, empty_body)
            .map_err(|e| match e {
                formualizer_eval::engine::EditorError::Excel(excel) => IoError::Engine(excel),
                other => IoError::from_backend("editor", other),
            })
    }
    fn set_value(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        value: LiteralValue,
    ) -> Result<(), IoError> {
        self.tx
            .set_cell_value(sheet, row, col, value)
            .map_err(|e| match e {
                formualizer_eval::engine::EditorError::Excel(excel) => IoError::Engine(excel),
                other => IoError::from_backend("editor", other),
            })
    }

    fn set_formula(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        formula: &str,
    ) -> Result<(), IoError> {
        let with_eq = if formula.starts_with('=') {
            formula.to_string()
        } else {
            format!("={formula}")
        };
        let ast = formualizer_parse::parser::parse(&with_eq)
            .map_err(|e| IoError::from_backend("parser", e))?;
        self.tx
            .set_cell_formula(sheet, row, col, ast)
            .map_err(|e| match e {
                formualizer_eval::engine::EditorError::Excel(excel) => IoError::Engine(excel),
                other => IoError::from_backend("editor", other),
            })
    }

    fn set_values(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        rows: &[Vec<LiteralValue>],
    ) -> Result<(), IoError> {
        for (ri, rvals) in rows.iter().enumerate() {
            let r = start_row + ri as u32;
            for (ci, v) in rvals.iter().enumerate() {
                let c = start_col + ci as u32;
                self.set_value(sheet, r, c, v.clone())?;
            }
        }
        Ok(())
    }

    fn write_range(
        &mut self,
        sheet: &str,
        _start: (u32, u32),
        cells: BTreeMap<(u32, u32), crate::traits::CellData>,
    ) -> Result<(), IoError> {
        for ((r, c), d) in cells.into_iter() {
            if let Some(v) = d.value {
                self.set_value(sheet, r, c, v)?;
            }
            if let Some(f) = d.formula.as_ref() {
                self.set_formula(sheet, r, c, f)?;
            }
        }
        Ok(())
    }

    fn set_row_hidden(&mut self, sheet: &str, row: u32, hidden: bool) -> Result<(), IoError> {
        self.tx
            .set_row_hidden(sheet, row, hidden, RowVisibilitySource::Manual)
            .map_err(|e| match e {
                formualizer_eval::engine::EditorError::Excel(excel) => IoError::Engine(excel),
                other => IoError::from_backend("editor", other),
            })
    }

    fn set_rows_hidden(
        &mut self,
        sheet: &str,
        start_row: u32,
        end_row: u32,
        hidden: bool,
    ) -> Result<(), IoError> {
        self.tx
            .set_rows_hidden(
                sheet,
                start_row,
                end_row,
                hidden,
                RowVisibilitySource::Manual,
            )
            .map_err(|e| match e {
                formualizer_eval::engine::EditorError::Excel(excel) => IoError::Engine(excel),
                other => IoError::from_backend("editor", other),
            })
    }
}

/// [`TxOps`] on a source-preserving workbook. A cell write is checked against
/// the source before the engine sees it and recorded in the overlay once the
/// engine took it; the overlay change is kept or undone with the transaction.
/// Anything else the action does invalidates the sink when it commits.
#[cfg(feature = "xlsx-recalc")]
struct PreservingOps<'o, 's> {
    inner: &'o mut dyn WorkbookActionOps,
    sink: &'s mut XlsxPreservingSink<'static>,
    action: &'o str,
    /// Why the action, once committed, invalidates the sink.
    invalidation: Option<String>,
}
#[cfg(feature = "xlsx-recalc")]
impl WorkbookActionOps for PreservingOps<'_, '_> {
    fn engine(&self) -> &formualizer_eval::engine::Engine<WBResolver> {
        self.inner.engine()
    }

    fn resize_table_body(
        &mut self,
        name: &str,
        new_end_row: u32,
        empty_body: bool,
    ) -> Result<formualizer_eval::engine::TableMetadata, IoError> {
        let body = |table: &formualizer_eval::engine::TableMetadata| {
            if table.empty_body {
                0
            } else {
                (table.end_row + 1)
                    .saturating_sub(table.start_row)
                    .saturating_sub(u32::from(table.header_row) + u32::from(table.totals_row))
            }
        };
        let before = self.inner.engine().table_metadata(name);
        let after = self
            .inner
            .resize_table_body(name, new_end_row, empty_body)?;
        // A resize to the extent the table already has changes nothing.
        let same = before.as_ref().is_some_and(|before| {
            before.end_row == after.end_row && before.empty_body == after.empty_body
        });
        if !same && self.invalidation.is_none() {
            self.invalidation = Some(format!(
                "table \"{name}\" resized: {} to {} body rows (action {})",
                before.as_ref().map_or(0, body),
                body(&after),
                self.action
            ));
        }
        Ok(after)
    }

    fn set_value(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        value: LiteralValue,
    ) -> Result<(), IoError> {
        if self.invalidation.is_some() {
            // The sink goes with this action: nothing left to mirror.
            return self.inner.set_value(sheet, row, col, value);
        }
        match self
            .sink
            .plan_literal(self.inner.engine(), sheet, row, col, &value)?
        {
            Planned::Noop => Ok(()),
            Planned::Write(write) => {
                self.inner.set_value(sheet, row, col, write.literal())?;
                self.sink.record(*write);
                Ok(())
            }
        }
    }

    fn set_formula(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        formula: &str,
    ) -> Result<(), IoError> {
        if self.invalidation.is_some() {
            return self.inner.set_formula(sheet, row, col, formula);
        }
        Err(IoError::Unsupported {
            feature: "formula edit on a source-preserving workbook".into(),
            context: format!("{sheet}!R{row}C{col} (action {})", self.action),
        })
    }

    fn set_values(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        rows: &[Vec<LiteralValue>],
    ) -> Result<(), IoError> {
        if self.invalidation.is_none() {
            // The rows of the block are indexed together, ahead of the
            // per-cell checks.
            self.sink.index_edit_rows(
                (0..rows.len()).map(|ri| (sheet, start_row.saturating_add(ri as u32))),
            )?;
        }
        for (ri, rvals) in rows.iter().enumerate() {
            let r = start_row + ri as u32;
            for (ci, v) in rvals.iter().enumerate() {
                let c = start_col + ci as u32;
                self.set_value(sheet, r, c, v.clone())?;
            }
        }
        Ok(())
    }

    fn write_range(
        &mut self,
        sheet: &str,
        _start: (u32, u32),
        cells: BTreeMap<(u32, u32), crate::traits::CellData>,
    ) -> Result<(), IoError> {
        if self.invalidation.is_none() {
            self.sink
                .index_edit_rows(cells.keys().map(|&(row, _)| (sheet, row)))?;
        }
        for ((r, c), d) in cells.into_iter() {
            if let Some(v) = d.value {
                self.set_value(sheet, r, c, v)?;
            }
            if let Some(f) = d.formula.as_ref() {
                self.set_formula(sheet, r, c, f)?;
            }
        }
        Ok(())
    }

    fn set_row_hidden(&mut self, sheet: &str, row: u32, hidden: bool) -> Result<(), IoError> {
        self.inner.set_row_hidden(sheet, row, hidden)?;
        if self.invalidation.is_none() {
            self.invalidation = Some(format!(
                "row {row} of sheet \"{sheet}\" was {} (action {})",
                if hidden { "hidden" } else { "shown" },
                self.action
            ));
        }
        Ok(())
    }

    fn set_rows_hidden(
        &mut self,
        sheet: &str,
        start_row: u32,
        end_row: u32,
        hidden: bool,
    ) -> Result<(), IoError> {
        self.inner
            .set_rows_hidden(sheet, start_row, end_row, hidden)?;
        if self.invalidation.is_none() {
            self.invalidation = Some(format!(
                "rows {start_row} to {end_row} of sheet \"{sheet}\" were {} (action {})",
                if hidden { "hidden" } else { "shown" },
                self.action
            ));
        }
        Ok(())
    }
}

/// Transactional edit surface for `Workbook::action`.
///
/// This wrapper exists to avoid aliasing `&mut Workbook` while an Engine transaction is active.
/// It intentionally exposes only valueful edit operations that can participate in rollback.
pub struct WorkbookAction<'a> {
    ops: &'a mut dyn WorkbookActionOps,
}

impl WorkbookAction<'_> {
    /// Resize a native table as part of this reversible action.
    pub fn resize_table(
        &mut self,
        name: &str,
        new_end_row: u32,
    ) -> Result<formualizer_eval::engine::TableMetadata, IoError> {
        self.resize_table_body(name, new_end_row, false)
    }

    /// Set the logical body state while retaining a physical Excel row.
    pub fn resize_table_body(
        &mut self,
        name: &str,
        new_end_row: u32,
        empty_body: bool,
    ) -> Result<formualizer_eval::engine::TableMetadata, IoError> {
        self.ops.resize_table_body(name, new_end_row, empty_body)
    }

    #[inline]
    pub fn set_value(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        value: LiteralValue,
    ) -> Result<(), IoError> {
        validate_excel_coord(sheet, row, col)?;
        reject_cached_external_sheet(sheet)?;
        self.ops
            .set_value(sheet, row, col, value.finite_or_num_error())
    }

    #[inline]
    pub fn set_formula(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        formula: &str,
    ) -> Result<(), IoError> {
        validate_excel_coord(sheet, row, col)?;
        reject_cached_external_sheet(sheet)?;
        self.ops.set_formula(sheet, row, col, formula)
    }

    #[inline]
    pub fn set_values(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        rows: &[Vec<LiteralValue>],
    ) -> Result<(), IoError> {
        validate_excel_block(sheet, start_row, start_col, rows)?;
        reject_cached_external_sheet(sheet)?;
        let rows = finite_rows(rows);
        self.ops.set_values(sheet, start_row, start_col, &rows)
    }

    #[inline]
    pub fn write_range(
        &mut self,
        sheet: &str,
        start: (u32, u32),
        mut cells: BTreeMap<(u32, u32), crate::traits::CellData>,
    ) -> Result<(), IoError> {
        for &(r, c) in cells.keys() {
            validate_excel_coord(sheet, r, c)?;
        }
        reject_cached_external_sheet(sheet)?;
        finite_cell_values(&mut cells);
        self.ops.write_range(sheet, start, cells)
    }

    #[inline]
    pub fn set_row_hidden(&mut self, sheet: &str, row: u32, hidden: bool) -> Result<(), IoError> {
        self.ops.set_row_hidden(sheet, row, hidden)
    }

    #[inline]
    pub fn set_rows_hidden(
        &mut self,
        sheet: &str,
        start_row: u32,
        end_row: u32,
        hidden: bool,
    ) -> Result<(), IoError> {
        self.ops.set_rows_hidden(sheet, start_row, end_row, hidden)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WorkbookMode {
    /// Fastpath parity with direct Engine usage.
    Ephemeral,
    /// Default workbook behavior (deferred graph build; changelog disabled by default).
    Interactive,
}

#[derive(Clone, Debug)]
pub struct WorkbookConfig {
    pub eval: formualizer_eval::engine::EvalConfig,
    pub enable_changelog: bool,
    pub ingest_limits: formualizer_eval::engine::WorkbookLoadLimits,
}

impl WorkbookConfig {
    /// Default bounded history limit for interactive workbooks.
    pub const DEFAULT_INTERACTIVE_HISTORY_LIMIT: usize = 10_000;

    pub fn ephemeral() -> Self {
        Self {
            eval: formualizer_eval::engine::EvalConfig::default(),
            enable_changelog: false,
            ingest_limits: formualizer_eval::engine::WorkbookLoadLimits::default(),
        }
    }

    pub fn interactive() -> Self {
        let eval = formualizer_eval::engine::EvalConfig {
            defer_graph_building: true,
            formula_parse_policy: formualizer_eval::engine::FormulaParsePolicy::CoerceToError,
            max_changelog_events: Some(Self::DEFAULT_INTERACTIVE_HISTORY_LIMIT),
            ..Default::default()
        };
        Self {
            eval,
            enable_changelog: false,
            ingest_limits: formualizer_eval::engine::WorkbookLoadLimits::default(),
        }
    }

    pub fn with_changelog(mut self, enabled: bool) -> Self {
        self.enable_changelog = enabled;
        self
    }

    pub fn with_history_limit(mut self, limit: Option<usize>) -> Self {
        self.eval.max_changelog_events = limit;
        self
    }

    pub fn with_ingest_limits(
        mut self,
        ingest_limits: formualizer_eval::engine::WorkbookLoadLimits,
    ) -> Self {
        self.ingest_limits = ingest_limits;
        self
    }

    /// Record the FormulaPlane span-evaluation preference.
    ///
    /// Accepted and ignored by the engine: FormulaPlane spans were removed and
    /// the dependency authority is the only runtime path. Enabling this still
    /// stores `FormulaPlaneMode::AuthoritativeExperimental` in this config.
    pub fn with_span_evaluation(mut self, enabled: bool) -> Self {
        self.eval.formula_plane_mode = if enabled {
            formualizer_eval::engine::FormulaPlaneMode::AuthoritativeExperimental
        } else {
            formualizer_eval::engine::FormulaPlaneMode::Off
        };
        self
    }

    pub fn with_formula_plane_mode(
        mut self,
        mode: formualizer_eval::engine::FormulaPlaneMode,
    ) -> Self {
        self.eval.formula_plane_mode = mode;
        self
    }

    pub fn span_evaluation_enabled(&self) -> bool {
        self.eval.formula_plane_mode
            == formualizer_eval::engine::FormulaPlaneMode::AuthoritativeExperimental
    }
}

impl Default for Workbook {
    fn default() -> Self {
        Self::new()
    }
}

impl Workbook {
    pub fn new_with_config(mut config: WorkbookConfig) -> Self {
        config.eval.arrow_storage_enabled = true;
        config.eval.delta_overlay_enabled = true;
        config.eval.write_formula_overlay_enabled = true;

        let history_limit = config.eval.max_changelog_events;
        let ingest_limits = config.ingest_limits.clone();
        let custom_functions = Arc::new(RwLock::new(BTreeMap::new()));
        let custom_function_revision = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let resolver = WBResolver::new(
            custom_functions.clone(),
            Arc::clone(&custom_function_revision),
        );
        let mut engine = formualizer_eval::engine::Engine::new(resolver, config.eval);
        engine.set_workbook_load_limits(ingest_limits);

        let mut log = formualizer_eval::engine::ChangeLog::new();
        log.set_enabled(config.enable_changelog);
        log.set_max_changelog_events(history_limit);
        let mut undo = formualizer_eval::engine::graph::editor::undo_engine::UndoEngine::new();
        undo.set_max_actions(history_limit);
        Self {
            engine,
            custom_functions,
            custom_function_revision,
            wasm_plugins: WasmPluginManager::default(),
            enable_changelog: config.enable_changelog,
            log,
            spill_action_history: SpillActionHistory::default(),
            undo,
            calc_settings: None,
            name_import_diagnostics: Vec::new(),
            sheet_import_diagnostics: Vec::new(),
            #[cfg(feature = "xlsx-recalc")]
            cached_external_link_indices: Vec::new(),
            #[cfg(feature = "xlsx-recalc")]
            refused_external_formulas: HashMap::new(),
            #[cfg(feature = "xlsx-recalc")]
            preserving: None,
        }
    }
    pub fn new_with_mode(mode: WorkbookMode) -> Self {
        let config = match mode {
            WorkbookMode::Ephemeral => WorkbookConfig::ephemeral(),
            WorkbookMode::Interactive => WorkbookConfig::interactive(),
        };
        Self::new_with_config(config)
    }
    pub fn new() -> Self {
        Self::new_with_mode(WorkbookMode::Interactive)
    }

    #[cfg(any(feature = "xlsx-recalc", feature = "umya"))]
    pub fn to_xlsx_bytes(&self) -> Result<Vec<u8>, IoError> {
        crate::xlsx_writer::write_workbook_to_xlsx_bytes(self)
    }

    /// Open an XLSX package for editing and recalculation that keeps
    /// everything it does not touch: the workbook can be saved back with
    /// [`Workbook::save_preserving`], byte for byte the source but for the
    /// edited cells and the recalculated formula caches.
    ///
    /// The package is admitted and ingested as
    /// [`recalculate_xlsx_bytes`](crate::recalculate_xlsx_bytes) does, with
    /// `options`: an input that function refuses is refused here, and a
    /// refusal that depends on the source alone is raised now rather than
    /// at the first pass. This is a stricter reader than
    /// [`Workbook::from_reader`], and it evaluates source formulas as Excel
    /// stored them (legacy implicit intersection included), so the two can
    /// compute different values for the same file.
    ///
    /// The workbook is used like any other: [`Workbook::evaluate_all`] is a
    /// full pass, [`Workbook::set_value`] and the other value setters edit
    /// cells, and both can be repeated as often as needed before a save.
    /// While the source is attached
    /// ([`Workbook::has_preserving_sink`]):
    ///
    /// - a cell write the source cannot take (an array formula's cells, a
    ///   shared formula's first cell, a data table, a table's header or
    ///   totals row, a merged cell other than its top-left, a chartsheet, a
    ///   formula) fails with
    ///   [`IoError::Unsupported`] and changes nothing;
    /// - a call that changes anything else the package stores (sheets,
    ///   names, tables, row visibility, [`Workbook::engine_mut`]) works as
    ///   on any workbook and releases the source, with the reason reported
    ///   by [`Workbook::preservation_status`];
    /// - `NOW()`/`TODAY()` observe one instant, sampled here, in every pass;
    /// - temporal values read as serial numbers, undo/redo and stepwise
    ///   recalculation are refused, and [`Workbook::get_formula`] returns
    ///   the formula text of the file.
    #[cfg(feature = "xlsx-recalc")]
    pub fn open_preserving(
        bytes: impl Into<Arc<[u8]>>,
        options: XlsxRecalculateOptions,
    ) -> Result<Self, IoError> {
        let mut workbook = Self::new_with_config(WorkbookConfig::ephemeral());
        // The engine is built on this workbook's resolver, so functions
        // registered on the workbook reach the source's formulas.
        let resolver = WBResolver::new(
            workbook.custom_functions.clone(),
            Arc::clone(&workbook.custom_function_revision),
        );
        let (sink, engine) = XlsxPreservingSink::open_workbook(bytes.into(), options, resolver)?;
        workbook.engine = engine;
        workbook.preserving = Some(Box::new(sink));
        Ok(workbook)
    }

    /// [`Workbook::open_preserving`] of a file, read within
    /// `options.limits.max_input_bytes`.
    #[cfg(all(feature = "xlsx-recalc", not(target_arch = "wasm32")))]
    pub fn open_preserving_file(
        path: &std::path::Path,
        options: XlsxRecalculateOptions,
    ) -> Result<Self, IoError> {
        use std::io::Read;
        let mut source = Vec::new();
        std::fs::File::open(path)?
            .take((options.limits.max_input_bytes as u64).saturating_add(1))
            .read_to_end(&mut source)?;
        Self::open_preserving(source, options)
    }

    /// Whether the source package is attached: a source-preserving save will
    /// be possible after a full pass. False once a call released it.
    #[cfg(feature = "xlsx-recalc")]
    pub fn has_preserving_sink(&self) -> bool {
        self.preserving_live()
    }

    /// Where the workbook stands with respect to a source-preserving save,
    /// and why one would be refused now.
    #[cfg(feature = "xlsx-recalc")]
    pub fn preservation_status(&self) -> PreservationStatus {
        match &self.preserving {
            Some(sink) => {
                let mut status = sink.status();
                if sink.is_live() && self.engine.is_poisoned() {
                    status.state = PreservationState::Poisoned;
                    status.save_blocked_by = Some("the engine is poisoned".into());
                }
                status
            }
            None => PreservationStatus {
                state: PreservationState::None,
                pass: 0,
                edits: 0,
                save_blocked_by: Some(
                    "the workbook has no source package attached (open_preserving)".into(),
                ),
                last_pass: None,
            },
        }
    }

    /// Release the source package and everything kept for a
    /// source-preserving save. Nothing is written. Returns whether a source
    /// was attached. The workbook keeps its values and works as any other.
    #[cfg(feature = "xlsx-recalc")]
    pub fn detach_preserving(&mut self) -> bool {
        self.preserving.take().is_some_and(|sink| sink.is_live())
    }

    /// Edit cells of a source-preserving workbook, all or none: every edit
    /// is checked against the source first, and a refused one leaves the
    /// workbook as it was. An edit that gives a cell the value the source
    /// already has is not recorded.
    #[cfg(feature = "xlsx-recalc")]
    pub fn apply_preserving_edits(&mut self, edits: &[XlsxCellEdit]) -> Result<(), IoError> {
        if edits.is_empty() && self.preserving_live() {
            return Ok(());
        }
        self.preserving_batch(
            "apply_preserving_edits",
            |sink, engine| {
                sink.index_edit_rows(edits.iter().map(|edit| (edit.sheet.as_str(), edit.row)))?;
                for edit in edits {
                    if let Planned::Write(write) = sink.plan_content(engine, edit)? {
                        sink.record(*write);
                    }
                }
                Ok(())
            },
            |action| {
                for edit in edits {
                    let value = match &edit.content {
                        XlsxCellContent::Number(n) => LiteralValue::Number(*n),
                        XlsxCellContent::Text(text) => LiteralValue::Text(text.clone()),
                        XlsxCellContent::Boolean(b) => LiteralValue::Boolean(*b),
                        XlsxCellContent::Clear => LiteralValue::Empty,
                        XlsxCellContent::Formula(formula) => {
                            action.set_formula(&edit.sheet, edit.row, edit.col, formula)?;
                            continue;
                        }
                    };
                    action.set_value(&edit.sheet, edit.row, edit.col, value)?;
                }
                Ok(())
            },
        )
    }

    /// Undo every edit of one cell: the engine gets back the value or
    /// formula the cell had when the workbook was opened, and the save
    /// writes the source cell again. Returns whether the cell was edited.
    #[cfg(feature = "xlsx-recalc")]
    pub fn revert_preserving_cell(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
    ) -> Result<bool, IoError> {
        let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) else {
            return Err(state_error("no source package is attached"));
        };
        let Some((at, entry)) = sink.take_edit(sheet, row, col)? else {
            return Ok(false);
        };
        let restored = match &entry.prior_formula {
            Some(formula) => self
                .engine
                .set_cell_formula(sheet, row, col, formula.clone()),
            None => self
                .engine
                .set_cell_value(sheet, row, col, entry.prior_value.clone()),
        };
        match restored {
            Ok(()) => {
                sink.mark_dirty();
                self.invalidate_history_for_unjournaled_mutation();
                Ok(true)
            }
            Err(error) => {
                sink.restore_edit(at, row, col, entry);
                Err(IoError::Engine(error))
            }
        }
    }

    /// The cells edited since the workbook was opened, in sheet and
    /// row-major order, each with what it now holds.
    #[cfg(feature = "xlsx-recalc")]
    pub fn preserving_edits(&self) -> Vec<XlsxCellEdit> {
        self.preserving
            .as_deref()
            .map(XlsxPreservingSink::edits)
            .unwrap_or_default()
    }

    /// The source package with the edited cells and the last full pass's
    /// formula caches written into it; every other byte of every part is the
    /// source's. Needs a completed full pass with nothing changed since
    /// ([`PreservationState::Clean`]); it never evaluates. Calling it again
    /// in the same state gives the same bytes.
    #[cfg(feature = "xlsx-recalc")]
    pub fn to_preserved_xlsx_bytes(&self) -> Result<XlsxRecalculateResult, IoError> {
        let status = self.preservation_status();
        match (&self.preserving, status.state) {
            (Some(sink), PreservationState::Clean) => sink.materialize(Some(&self.engine)),
            _ => {
                Err(state_error(status.save_blocked_by.unwrap_or_else(|| {
                    "the workbook cannot be saved now".into()
                })))
            }
        }
    }

    /// [`Workbook::to_preserved_xlsx_bytes`] written to `output` through a
    /// temporary file in the same directory and an atomic rename. A symlink
    /// destination is refused and no failure leaves partial bytes behind.
    #[cfg(all(feature = "xlsx-recalc", not(target_arch = "wasm32")))]
    pub fn save_preserving(
        &self,
        output: &std::path::Path,
    ) -> Result<XlsxRecalculateResult, IoError> {
        let result = self.to_preserved_xlsx_bytes()?;
        let cancel = self
            .preserving
            .as_deref()
            .and_then(|sink| sink.cancel().clone());
        crate::xlsx::recalculate::preserving::write_output_atomic(
            output,
            &result.bytes,
            None,
            &cancel,
        )?;
        Ok(result)
    }

    /// Seed the workbook's random functions, as
    /// [`Engine::set_workbook_seed`](formualizer_eval::engine::Engine::set_workbook_seed).
    pub fn set_workbook_seed(&mut self, seed: u64) {
        self.engine.set_workbook_seed(seed);
        self.preserving_dirty();
    }

    /// Set when volatile functions recalculate, as
    /// [`Engine::set_volatile_level`](formualizer_eval::engine::Engine::set_volatile_level).
    pub fn set_volatile_level(&mut self, level: formualizer_eval::traits::VolatileLevel) {
        self.engine.set_volatile_level(level);
        self.preserving_dirty();
    }

    /// Set the resource budgets of later evaluations, as
    /// [`Engine::set_evaluation_resource_budgets`](formualizer_eval::engine::Engine::set_evaluation_resource_budgets).
    pub fn set_evaluation_resource_budgets(
        &mut self,
        budgets: formualizer_eval::engine::EvaluationBudgets,
    ) {
        self.engine.set_evaluation_resource_budgets(budgets);
    }

    /// Choose whether dates and times are read as native values or as serial
    /// numbers. A source-preserving workbook reads serials (an XLSX cache is
    /// a serial): native egress is refused while its source is attached.
    pub fn set_temporal_egress(
        &mut self,
        policy: formualizer_eval::engine::TemporalEgress,
    ) -> Result<(), IoError> {
        if policy == formualizer_eval::engine::TemporalEgress::Native {
            self.refuse_on_preserving("native temporal egress", || {
                "dates and times are read as serial numbers".into()
            })?;
        }
        self.engine.set_temporal_egress(policy);
        Ok(())
    }

    /// The source package is attached and can still be saved into.
    #[inline]
    fn preserving_live(&self) -> bool {
        #[cfg(feature = "xlsx-recalc")]
        {
            self.preserving
                .as_deref()
                .is_some_and(|sink| sink.is_live())
        }
        #[cfg(not(feature = "xlsx-recalc"))]
        {
            false
        }
    }

    /// The call changed something the source package cannot express:
    /// release the source. `reason` is what a later save is told.
    #[inline]
    fn invalidate_preserving(&mut self, reason: impl FnOnce() -> String) {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) {
            sink.invalidate(reason());
        }
        #[cfg(not(feature = "xlsx-recalc"))]
        let _ = reason;
    }

    /// The engine is no longer in the state the last full pass left.
    #[inline]
    fn preserving_dirty(&mut self) {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = &mut self.preserving {
            sink.mark_dirty();
        }
    }

    /// A partial evaluation is about to run: it never completes a pass.
    #[inline]
    fn preserving_partial_evaluation(&mut self) {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = &mut self.preserving {
            sink.partial_evaluation(&mut self.engine);
        }
    }

    /// A function was registered or removed: results can change.
    #[inline]
    fn preserving_functions_changed(&mut self) {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = &mut self.preserving {
            sink.functions_changed();
        }
    }

    /// Refuse `feature` while the source package is attached.
    #[inline]
    fn refuse_on_preserving(
        &self,
        feature: &str,
        context: impl FnOnce() -> String,
    ) -> Result<(), IoError> {
        if self.preserving_live() {
            return Err(IoError::Unsupported {
                feature: format!("{feature} on a source-preserving workbook"),
                context: context(),
            });
        }
        Ok(())
    }

    /// Write literal values to cells of a source-preserving workbook, all or
    /// none.
    #[cfg(feature = "xlsx-recalc")]
    fn preserving_literals(
        &mut self,
        action: &str,
        sheet: &str,
        cells: Vec<(u32, u32, LiteralValue)>,
    ) -> Result<(), IoError> {
        if cells.is_empty() {
            return Ok(());
        }
        self.preserving_batch(
            action,
            |sink, engine| {
                sink.index_edit_rows(cells.iter().map(|(row, _, _)| (sheet, *row)))?;
                for (row, col, value) in &cells {
                    if let Planned::Write(write) =
                        sink.plan_literal(engine, sheet, *row, *col, value)?
                    {
                        sink.record(*write);
                    }
                }
                Ok(())
            },
            |action| {
                for (row, col, value) in &cells {
                    action.set_value(sheet, *row, *col, value.clone())?;
                }
                Ok(())
            },
        )
    }

    /// Check a batch of edits without changing anything, then apply it in
    /// one action. `check` plans and records every edit in order, so each is
    /// checked against the ones before it; what it recorded is discarded.
    #[cfg(feature = "xlsx-recalc")]
    fn preserving_batch(
        &mut self,
        action: &str,
        check: impl FnOnce(
            &mut XlsxPreservingSink<'static>,
            &formualizer_eval::engine::Engine<WBResolver>,
        ) -> Result<(), IoError>,
        apply: impl FnOnce(&mut WorkbookAction<'_>) -> Result<(), IoError>,
    ) -> Result<(), IoError> {
        let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) else {
            return Err(state_error(
                self.preservation_status()
                    .save_blocked_by
                    .unwrap_or_else(|| "no source package is attached".into()),
            ));
        };
        if self.engine.is_poisoned() {
            return Err(state_error("the engine is poisoned"));
        }
        let checked = check(sink, &self.engine);
        sink.discard_checked();
        checked?;
        self.action(action, apply)
    }

    pub fn register_custom_function(
        &mut self,
        name: &str,
        options: CustomFnOptions,
        handler: Arc<dyn CustomFnHandler>,
    ) -> Result<(), ExcelError> {
        let done = self.register_custom_function_inner(name, options, handler);
        if done.is_ok() {
            self.preserving_functions_changed();
        }
        done
    }

    fn register_custom_function_inner(
        &mut self,
        name: &str,
        options: CustomFnOptions,
        handler: Arc<dyn CustomFnHandler>,
    ) -> Result<(), ExcelError> {
        let canonical_name = normalize_custom_fn_name(name)?;

        validate_custom_arity(&canonical_name, &options)?;

        if self.custom_functions.read().contains_key(&canonical_name) {
            return Err(ExcelError::new(ExcelErrorKind::Name).with_message(format!(
                "Custom function {canonical_name} is already registered"
            )));
        }

        if !options.allow_override_builtin
            && formualizer_eval::function_registry::get("", &canonical_name).is_some()
        {
            return Err(ExcelError::new(ExcelErrorKind::Name).with_message(format!(
                "Custom function {canonical_name} conflicts with a global function; set allow_override_builtin=true to override"
            )));
        }

        let info = CustomFnInfo {
            name: canonical_name.clone(),
            options: options.clone(),
        };
        let function = Arc::new(WorkbookCustomFunction::new(
            canonical_name.clone(),
            options,
            handler,
        ));

        {
            let mut registry = self.custom_functions.write();
            registry.insert(canonical_name, RegisteredCustomFn { info, function });
            self.custom_function_revision
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        Ok(())
    }

    /// Inspect a WASM module manifest and return module metadata without mutating workbook state.
    pub fn inspect_wasm_module_bytes(
        &self,
        wasm_bytes: &[u8],
    ) -> Result<WasmModuleInfo, ExcelError> {
        #[cfg(feature = "wasm_plugins")]
        {
            let manifest_json = extract_wasm_manifest_json_from_module(wasm_bytes)?;
            let manifest = parse_wasm_manifest_json(&manifest_json)?;
            let canonical_module_id = normalize_wasm_module_id(&manifest.module.id)?;
            Ok(wasm_module_info_from_manifest(
                canonical_module_id,
                wasm_bytes.len(),
                &manifest,
            ))
        }

        #[cfg(not(feature = "wasm_plugins"))]
        {
            let _ = wasm_bytes;
            Err(ExcelError::new(ExcelErrorKind::NImpl)
                .with_message("WASM module inspection requires the `wasm_plugins` feature"))
        }
    }

    pub fn register_wasm_module_bytes(
        &mut self,
        module_id: &str,
        wasm_bytes: &[u8],
    ) -> Result<WasmModuleInfo, ExcelError> {
        let canonical_module_id = normalize_wasm_module_id(module_id)?;

        #[cfg(feature = "wasm_plugins")]
        {
            self.wasm_plugins
                .register_module_bytes(&canonical_module_id, wasm_bytes)
        }

        #[cfg(not(feature = "wasm_plugins"))]
        {
            let _ = wasm_bytes;
            Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!(
                "WASM module registration for {canonical_module_id} requires the `wasm_plugins` feature"
            )))
        }
    }

    /// Inspect a WASM module file without mutating workbook state.
    pub fn inspect_wasm_module_file(
        &self,
        path: impl AsRef<std::path::Path>,
    ) -> Result<WasmModuleInfo, ExcelError> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let bytes = read_wasm_file_bytes(path.as_ref())?;
            self.inspect_wasm_module_bytes(&bytes)
        }

        #[cfg(target_arch = "wasm32")]
        {
            let _ = path;
            Err(ExcelError::new(ExcelErrorKind::NImpl)
                .with_message("WASM module file inspection is not available on wasm32 hosts"))
        }
    }

    /// Inspect all `*.wasm` files in a directory without mutating workbook state.
    pub fn inspect_wasm_modules_dir(
        &self,
        dir: impl AsRef<std::path::Path>,
    ) -> Result<Vec<WasmModuleInfo>, ExcelError> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let mut infos = Vec::new();
            for path in collect_wasm_files_in_dir(dir.as_ref())? {
                let bytes = read_wasm_file_bytes(&path)?;
                infos.push(self.inspect_wasm_module_bytes(&bytes)?);
            }
            Ok(infos)
        }

        #[cfg(target_arch = "wasm32")]
        {
            let _ = dir;
            Err(ExcelError::new(ExcelErrorKind::NImpl)
                .with_message("WASM module directory inspection is not available on wasm32 hosts"))
        }
    }

    /// Alias for clearer workbook-local terminology.
    pub fn attach_wasm_module_bytes(
        &mut self,
        module_id: &str,
        wasm_bytes: &[u8],
    ) -> Result<WasmModuleInfo, ExcelError> {
        self.register_wasm_module_bytes(module_id, wasm_bytes)
    }

    /// Attach a WASM module from a file path using the module id from its manifest.
    pub fn attach_wasm_module_file(
        &mut self,
        path: impl AsRef<std::path::Path>,
    ) -> Result<WasmModuleInfo, ExcelError> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let bytes = read_wasm_file_bytes(path.as_ref())?;
            let info = self.inspect_wasm_module_bytes(&bytes)?;
            self.attach_wasm_module_bytes(&info.module_id, &bytes)
        }

        #[cfg(target_arch = "wasm32")]
        {
            let _ = path;
            Err(ExcelError::new(ExcelErrorKind::NImpl)
                .with_message("WASM module file attachment is not available on wasm32 hosts"))
        }
    }

    /// Attach all `*.wasm` modules found in a directory.
    pub fn attach_wasm_modules_dir(
        &mut self,
        dir: impl AsRef<std::path::Path>,
    ) -> Result<Vec<WasmModuleInfo>, ExcelError> {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let mut attached = Vec::new();
            for path in collect_wasm_files_in_dir(dir.as_ref())? {
                attached.push(self.attach_wasm_module_file(path)?);
            }
            Ok(attached)
        }

        #[cfg(target_arch = "wasm32")]
        {
            let _ = dir;
            Err(ExcelError::new(ExcelErrorKind::NImpl)
                .with_message("WASM module directory attachment is not available on wasm32 hosts"))
        }
    }

    pub fn list_wasm_modules(&self) -> Vec<WasmModuleInfo> {
        self.wasm_plugins.list_module_infos()
    }

    pub fn unregister_wasm_module(&mut self, module_id: &str) -> Result<(), ExcelError> {
        let done = self.unregister_wasm_module_inner(module_id);
        if done.is_ok() {
            self.preserving_functions_changed();
        }
        done
    }

    fn unregister_wasm_module_inner(&mut self, module_id: &str) -> Result<(), ExcelError> {
        let canonical_module_id = normalize_wasm_module_id(module_id)?;

        #[cfg(feature = "wasm_plugins")]
        {
            self.wasm_plugins.unregister_module(&canonical_module_id)
        }

        #[cfg(not(feature = "wasm_plugins"))]
        {
            Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!(
                "WASM module unregistration for {canonical_module_id} requires the `wasm_plugins` feature"
            )))
        }
    }

    #[cfg(feature = "wasm_plugins")]
    #[doc(hidden)]
    pub fn set_wasm_runtime(&mut self, runtime: Arc<dyn WasmUdfRuntime>) {
        self.wasm_plugins.set_runtime(runtime);
    }

    #[cfg(all(feature = "wasm_runtime_wasmtime", not(target_arch = "wasm32")))]
    pub fn use_wasmtime_runtime(&mut self) {
        self.wasm_plugins
            .set_runtime(Arc::new(new_wasmtime_runtime()));
    }

    pub fn register_wasm_function(
        &mut self,
        name: &str,
        options: CustomFnOptions,
        spec: WasmFunctionSpec,
    ) -> Result<(), ExcelError> {
        let done = self.register_wasm_function_inner(name, options, spec);
        if done.is_ok() {
            self.preserving_functions_changed();
        }
        done
    }

    fn register_wasm_function_inner(
        &mut self,
        name: &str,
        options: CustomFnOptions,
        spec: WasmFunctionSpec,
    ) -> Result<(), ExcelError> {
        let canonical_name = normalize_custom_fn_name(name)?;
        validate_custom_arity(&canonical_name, &options)?;
        validate_wasm_spec(&spec)?;

        #[cfg(feature = "wasm_plugins")]
        {
            let module_id = normalize_wasm_module_id(&spec.module_id)?;
            let module = self.wasm_plugins.get(&module_id).ok_or_else(|| {
                ExcelError::new(ExcelErrorKind::Name)
                    .with_message(format!("WASM module {module_id} is not registered"))
            })?;

            if module.manifest.module.codec != spec.codec_version {
                return Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!(
                    "WASM codec mismatch for {canonical_name}: spec codec {} != module codec {}",
                    spec.codec_version, module.manifest.module.codec
                )));
            }

            if !module
                .manifest
                .functions
                .iter()
                .any(|function| function.export_name == spec.export_name)
            {
                return Err(ExcelError::new(ExcelErrorKind::Name).with_message(format!(
                    "WASM export {} is not declared in module {}",
                    spec.export_name, module_id
                )));
            }

            if self.custom_functions.read().contains_key(&canonical_name) {
                return Err(ExcelError::new(ExcelErrorKind::Name).with_message(format!(
                    "Custom function {canonical_name} is already registered"
                )));
            }

            if !options.allow_override_builtin
                && formualizer_eval::function_registry::get("", &canonical_name).is_some()
            {
                return Err(ExcelError::new(ExcelErrorKind::Name).with_message(format!(
                    "Custom function {canonical_name} conflicts with a global function; set allow_override_builtin=true to override"
                )));
            }

            let runtime = self.wasm_plugins.runtime();
            if !runtime.can_bind_functions() {
                return Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!(
                    "WASM plugin runtime integration is pending for {canonical_name} (module_id={}, export_name={}, codec_version={})",
                    module_id, spec.export_name, spec.codec_version
                )));
            }

            let info = CustomFnInfo {
                name: canonical_name.clone(),
                options: options.clone(),
            };
            let function = Arc::new(WorkbookWasmFunction {
                canonical_name: canonical_name.clone(),
                options,
                module_id,
                export_name: spec.export_name,
                codec_version: spec.codec_version,
                runtime_hint: spec.runtime_hint,
                runtime,
            });

            {
                let mut registry = self.custom_functions.write();
                registry.insert(canonical_name, RegisteredCustomFn { info, function });
                self.custom_function_revision
                    .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            }
            Ok(())
        }

        #[cfg(not(feature = "wasm_plugins"))]
        {
            Err(ExcelError::new(ExcelErrorKind::NImpl).with_message(format!(
                "WASM plugin registration for {canonical_name} requires the `wasm_plugins` feature (module_id={}, export_name={}, codec_version={})",
                spec.module_id, spec.export_name, spec.codec_version
            )))
        }
    }

    /// Alias for clearer workbook-local terminology.
    pub fn bind_wasm_function(
        &mut self,
        name: &str,
        options: CustomFnOptions,
        spec: WasmFunctionSpec,
    ) -> Result<(), ExcelError> {
        self.register_wasm_function(name, options, spec)
    }

    pub fn unregister_custom_function(&mut self, name: &str) -> Result<(), ExcelError> {
        let done = self.unregister_custom_function_inner(name);
        if done.is_ok() {
            self.preserving_functions_changed();
        }
        done
    }

    fn unregister_custom_function_inner(&mut self, name: &str) -> Result<(), ExcelError> {
        let canonical_name = normalize_custom_fn_name(name)?;
        {
            let mut registry = self.custom_functions.write();
            if registry.remove(&canonical_name).is_none() {
                return Err(ExcelError::new(ExcelErrorKind::Name).with_message(format!(
                    "Custom function {canonical_name} is not registered"
                )));
            }
            self.custom_function_revision
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        Ok(())
    }

    pub fn list_custom_functions(&self) -> Vec<CustomFnInfo> {
        self.custom_functions
            .read()
            .values()
            .map(|registered| registered.info.clone())
            .collect()
    }

    pub fn engine(&self) -> &formualizer_eval::engine::Engine<WBResolver> {
        &self.engine
    }
    /// The engine, for anything this type has no method for.
    ///
    /// On a workbook opened with [`Workbook::open_preserving`] this gives up
    /// the source-preserving save: what is done to the engine directly cannot
    /// be followed. The workbook keeps working as any other.
    pub fn engine_mut(&mut self) -> &mut formualizer_eval::engine::Engine<WBResolver> {
        self.invalidate_preserving(|| "engine_mut() gave direct access to the engine".into());
        &mut self.engine
    }
    /// Read-only access to the workbook changelog (audit trail of graph/staged mutations).
    ///
    /// Primarily for tests and tooling that need to introspect recorded events.
    pub fn changelog(&self) -> &formualizer_eval::engine::ChangeLog {
        &self.log
    }
    /// Whether an internal engine panic has permanently disabled work.
    /// Reads may expose stale values; discard the workbook when true.
    pub fn is_poisoned(&self) -> bool {
        self.engine.is_poisoned()
    }

    pub fn eval_config(&self) -> &formualizer_eval::engine::EvalConfig {
        &self.engine.config
    }

    pub fn last_formula_ingest_report(
        &self,
    ) -> Option<formualizer_eval::engine::FormulaIngestReport> {
        self.engine.last_formula_ingest_report().cloned()
    }

    pub fn formula_ingest_report_total(&self) -> formualizer_eval::engine::FormulaIngestReport {
        self.engine.formula_ingest_report_total().clone()
    }

    pub fn has_staged_formulas(&self) -> bool {
        self.engine.has_staged_formulas()
    }

    pub fn deterministic_mode(&self) -> &formualizer_eval::engine::DeterministicMode {
        &self.engine.config.deterministic_mode
    }

    pub fn set_deterministic_mode(
        &mut self,
        mode: formualizer_eval::engine::DeterministicMode,
    ) -> Result<(), IoError> {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) {
            // The engine rebuilds its clock from the mode: pin it again.
            self.engine
                .set_deterministic_mode(mode.clone())
                .map_err(IoError::Engine)?;
            sink.repin(&mut self.engine, &mode);
            return Ok(());
        }
        self.engine
            .set_deterministic_mode(mode)
            .map_err(IoError::Engine)
    }

    // Changelog controls
    pub fn changelog_enabled(&self) -> bool {
        self.enable_changelog
    }

    /// Whether [`Workbook::undo`] currently has an intact action/change to revert.
    pub fn can_undo(&self) -> bool {
        if self.enable_changelog {
            !self.log.is_empty() && !self.log.last_group_indices().is_empty()
        } else {
            self.undo.actions_done_len() > 0
        }
    }

    /// Whether [`Workbook::redo`] currently has an undone action/change to replay.
    pub fn can_redo(&self) -> bool {
        if self.enable_changelog {
            self.undo.undone_len() > 0
        } else {
            self.undo.actions_undone_len() > 0
        }
    }

    pub fn set_changelog_enabled(&mut self, enabled: bool) {
        while self.log.compound_depth() > 0 {
            self.log.end_compound();
        }
        self.spill_action_history.cells.clear();
        if !enabled {
            self.clear_logged_history_if_non_empty();
        }
        self.enable_changelog = enabled;
        self.log.set_enabled(enabled);
    }

    #[inline]
    fn clear_action_history_if_non_empty(&mut self) {
        if self.undo.actions_done_len() == 0 && self.undo.actions_undone_len() == 0 {
            return;
        }
        while self.undo.pop_undo_action().is_some() {}
        while self.undo.pop_redo_action().is_some() {}
    }

    #[inline]
    fn on_forward_logged_mutation(&mut self) {
        if self.undo.undone_len() > 0 {
            self.undo.clear_logged_redo();
        }
        self.clear_action_history_if_non_empty();
    }

    #[inline]
    fn clear_logged_history_if_non_empty(&mut self) {
        if self.log.is_empty()
            && self.undo.undone_len() == 0
            && self.log.compound_depth() == 0
            && self.spill_action_history.cells.is_empty()
        {
            return;
        }
        self.log.clear();
        self.undo.clear_logged_redo();
        self.spill_action_history.cells.clear();
    }

    #[inline]
    fn has_any_history(&self) -> bool {
        !self.log.is_empty()
            || self.undo.undone_len() > 0
            || self.log.compound_depth() > 0
            || !self.spill_action_history.cells.is_empty()
            || self.undo.actions_done_len() > 0
            || self.undo.actions_undone_len() > 0
    }

    /// Enforce the contiguous-history invariant: any unjournaled mutation clears
    /// both logged undo/redo and action-journal stacks. Fast-path emptiness
    /// checks keep the hot path free when no history is present.
    #[inline]
    fn invalidate_history_for_unjournaled_mutation(&mut self) {
        self.clear_logged_history_if_non_empty();
        self.clear_action_history_if_non_empty();
    }

    /// Maximum number of retained changelog events and undo/redo actions (`None` = unbounded).
    pub fn history_limit(&self) -> Option<usize> {
        self.log.max_changelog_events()
    }

    /// Configure the retained history limit for both the changelog and undo/redo stacks.
    ///
    /// Passing `Some(limit)` immediately evicts oldest retained history FIFO to `limit`.
    /// Passing `None` disables the cap (unbounded history).
    pub fn set_history_limit(&mut self, limit: Option<usize>) {
        self.engine.config.max_changelog_events = limit;
        self.log.set_max_changelog_events(limit);
        self.undo.set_max_actions(limit);
    }

    // Changelog metadata
    pub fn set_actor_id(&mut self, actor_id: Option<String>) {
        self.log.set_actor_id(actor_id);
    }

    pub fn set_correlation_id(&mut self, correlation_id: Option<String>) {
        self.log.set_correlation_id(correlation_id);
    }

    pub fn set_reason(&mut self, reason: Option<String>) {
        self.log.set_reason(reason);
    }

    /// Read the staged formula text for a single cell (cloned), if any.
    ///
    /// Cheap O(per-sheet) lookup used to snapshot the *old* staged state of a
    /// cell before mutating it, so a per-cell delta can be recorded for undo.
    fn staged_formula_cell(&self, sheet: &str, row: u32, col: u32) -> Option<String> {
        self.engine.get_staged_formula_text(sheet, row, col)
    }

    /// Record a per-cell staged-formula delta for undo/redo.
    ///
    /// `before` is the staged text prior to the edit; `after` is the staged text
    /// after the edit. No-op when the value is unchanged or the changelog is off.
    /// This replaces the former full before/after snapshot pair (see #126), so a
    /// sequence of N staged-formula edits costs O(N) changelog memory, not O(N^2).
    fn record_staged_formula_cell_change(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        before: Option<String>,
        after: Option<String>,
    ) {
        if !self.enable_changelog {
            return;
        }
        if before == after {
            return;
        }
        self.log.record(
            formualizer_eval::engine::graph::editor::change_log::ChangeEvent::StagedFormulaCellChanged {
                sheet: sheet.to_string(),
                row,
                col,
                old: before,
                new: after,
            },
        );
    }

    pub fn begin_action(&mut self, description: impl Into<String>) {
        if self.enable_changelog {
            if self.log.compound_depth() == 0 {
                let history = &mut self.spill_action_history;
                history.cells.clear();
                history.next_seq = self.log.next_seq();
                history.spill_clear_revision = self.log.spill_clear_revision();
            }
            self.log.begin_compound(description.into());
        }
    }
    pub fn end_action(&mut self) {
        if self.enable_changelog {
            self.log.end_compound();
            if self.log.compound_depth() == 0 {
                self.spill_action_history.cells.clear();
            }
        }
    }

    /// Execute an atomic workbook action.
    ///
    /// When changelog is enabled, this delegates to `Engine::action_with_logger` and therefore:
    /// - logs changes into the changelog as a compound
    /// - rolls back graph + Arrow-truth value changes on error
    /// - truncates the changelog on rollback
    ///
    /// The closure receives a `WorkbookAction` rather than `&mut Workbook` to avoid aliasing
    /// `&mut Workbook` while the Engine transaction is active.
    pub fn action<T>(
        &mut self,
        name: &str,
        f: impl FnOnce(&mut WorkbookAction<'_>) -> Result<T, IoError>,
    ) -> Result<T, IoError> {
        self.engine.begin_deferred_dirty();
        let wb_ptr: *mut Workbook = self;
        let _dirty_guard = WorkbookDeferredDirtyGuard {
            wb: wb_ptr,
            _marker: std::marker::PhantomData,
        };
        unsafe { &mut *wb_ptr }.action_inner(name, f)
    }

    fn action_inner<T>(
        &mut self,
        name: &str,
        f: impl FnOnce(&mut WorkbookAction<'_>) -> Result<T, IoError>,
    ) -> Result<T, IoError> {
        let mut user_err: Option<IoError> = None;
        // A source-preserving workbook checks every cell write against its
        // source and mirrors it in the overlay, inside the transaction.
        #[cfg(feature = "xlsx-recalc")]
        let mut sink = self.preserving.as_deref_mut().filter(|sink| sink.is_live());
        #[cfg(feature = "xlsx-recalc")]
        let preserving = sink.is_some();
        #[cfg(not(feature = "xlsx-recalc"))]
        let preserving = false;
        #[cfg(feature = "xlsx-recalc")]
        let mut invalidation: Option<String> = None;
        let mut skipped_literal = false;
        let run = |tx: &mut formualizer_eval::engine::EngineAction<'_, WBResolver>| {
            let mut ops = TxOps { tx };
            #[cfg(feature = "xlsx-recalc")]
            let result = match sink.as_deref_mut() {
                Some(sink) => {
                    let mut guarded = PreservingOps {
                        inner: &mut ops,
                        sink,
                        action: name,
                        invalidation: None,
                    };
                    let result = f(&mut WorkbookAction { ops: &mut guarded });
                    invalidation = guarded.invalidation;
                    result
                }
                None => f(&mut WorkbookAction { ops: &mut ops }),
            };
            #[cfg(not(feature = "xlsx-recalc"))]
            let result = f(&mut WorkbookAction { ops: &mut ops });
            skipped_literal = ops.tx.skipped_unchanged_literal();
            result.map_err(|e| {
                user_err = Some(e);
                formualizer_eval::engine::EditorError::TransactionFailed {
                    reason: "Workbook::action aborted".to_string(),
                }
            })
        };
        let skip_unchanged = self.engine.config.skip_unchanged_literal_writes;
        let seq_before = self.log.next_seq();
        let outcome = if self.enable_changelog {
            self.engine
                .action_with_logger(&mut self.log, name, run)
                .map(|out| (out, None))
        } else {
            self.engine
                .action_atomic_journal(name.to_string(), run)
                .map(|(out, journal)| (out, Some(journal)))
        };
        // The overlay follows the transaction: kept when it committed,
        // undone when it rolled back. What the action did beyond cell
        // content takes effect only with it.
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = sink {
            let committed = outcome.is_ok();
            sink.end_action(committed);
            if let Some(reason) = invalidation.filter(|_| committed) {
                sink.invalidate(reason);
            }
        }
        if !self.enable_changelog {
            self.sync_spill_action_history();
        }
        if let Some(e) = user_err {
            return Err(e);
        }
        let (out, journal) = outcome.map_err(editor_error)?;
        match journal {
            None if skip_unchanged && self.log.next_seq() == seq_before => {}
            None => self.on_forward_logged_mutation(),
            // Only a skipped write leaves history alone. An explicitly empty
            // action is still an action, as it is with the changelog on.
            Some(journal)
                if skipped_literal && journal.graph.is_empty() && journal.arrow.is_empty() => {}
            Some(journal) => {
                self.clear_logged_history_if_non_empty();
                // An edit of a source-preserving workbook is never undone
                // (the cell is reverted instead): no journal is kept for it.
                if !preserving {
                    self.undo.push_action(journal);
                }
            }
        }
        Ok(out)
    }
    pub fn undo(&mut self) -> Result<(), IoError> {
        self.refuse_on_preserving("undo", || "revert_preserving_cell reverts one cell".into())?;
        self.engine.begin_deferred_dirty();
        let wb_ptr: *mut Workbook = self;
        let _dirty_guard = WorkbookDeferredDirtyGuard {
            wb: wb_ptr,
            _marker: std::marker::PhantomData,
        };
        unsafe { &mut *wb_ptr }.undo_inner()
    }

    #[inline]
    fn has_action_journal(&self) -> bool {
        self.undo.actions_done_len() > 0 || self.undo.actions_undone_len() > 0
    }

    fn undo_inner(&mut self) -> Result<(), IoError> {
        if self.enable_changelog {
            self.engine
                .undo_logged(&mut self.undo, &mut self.log)
                .map_err(|e| IoError::from_backend("editor", e))?;
            self.sync_spill_action_history();
        } else if self.has_action_journal() {
            self.engine
                .undo_action(&mut self.undo)
                .map_err(|e| IoError::from_backend("editor", e))?;
        } else {
            return Err(IoError::HistoryDisabled);
        }
        Ok(())
    }
    pub fn redo(&mut self) -> Result<(), IoError> {
        self.refuse_on_preserving("redo", || "revert_preserving_cell reverts one cell".into())?;
        self.engine.begin_deferred_dirty();
        let wb_ptr: *mut Workbook = self;
        let _dirty_guard = WorkbookDeferredDirtyGuard {
            wb: wb_ptr,
            _marker: std::marker::PhantomData,
        };
        unsafe { &mut *wb_ptr }.redo_inner()
    }

    fn redo_inner(&mut self) -> Result<(), IoError> {
        if self.enable_changelog {
            self.engine
                .redo_logged(&mut self.undo, &mut self.log)
                .map_err(|e| IoError::from_backend("editor", e))?;
            self.sync_spill_action_history();
        } else if self.has_action_journal() {
            self.engine
                .redo_action(&mut self.undo)
                .map_err(|e| IoError::from_backend("editor", e))?;
        } else {
            return Err(IoError::HistoryDisabled);
        }
        Ok(())
    }

    /// Reserve Arrow storage for a batch without changing any cell values.
    pub fn ensure_sheet_capacity(&mut self, sheet: &str, max_row: usize, max_col: usize) {
        if self.engine.sheet_store().sheet(sheet).is_none() {
            self.invalidate_preserving(|| {
                format!("sheet \"{sheet}\" was created (ensure_sheet_capacity)")
            });
        }
        self.ensure_arrow_sheet_capacity(sheet, max_row, max_col);
    }

    fn ensure_arrow_sheet_capacity(&mut self, sheet: &str, min_rows: usize, min_cols: usize) {
        use formualizer_eval::arrow_store::ArrowSheet;

        if self.engine.sheet_store().sheet(sheet).is_none() {
            let date_system = self.engine.config.date_system;
            self.engine.sheet_store_mut().sheets.push(ArrowSheet {
                name: std::sync::Arc::<str>::from(sheet),
                date_system,
                columns: Vec::new(),
                nrows: 0,
                chunk_starts: Vec::new(),
                chunk_rows: 32 * 1024,
            });
        }

        let asheet = self
            .engine
            .sheet_store_mut()
            .sheet_mut(sheet)
            .expect("ArrowSheet must exist");

        // Ensure rows first so nrows/chunk_starts are updated before extending columns.
        if min_rows > asheet.nrows as usize {
            asheet.ensure_row_capacity(min_rows);
        }

        // Extend columns lazily (no dense empty chunks allocated for untouched columns, B5).
        let cur_cols = asheet.columns.len();
        if min_cols > cur_cols {
            asheet.columns.extend((cur_cols..min_cols).map(|idx| {
                formualizer_eval::arrow_store::ArrowColumn {
                    chunks: Vec::new(),
                    sparse_chunks: rustc_hash::FxHashMap::default(),
                    index: idx as u32,
                }
            }));
        }
    }

    fn enforce_write_limits(
        &self,
        sheet: &str,
        max_row: u32,
        max_col: u32,
        written_cells: usize,
    ) -> Result<(), IoError> {
        if max_row == 0 || max_col == 0 {
            return Ok(());
        }
        let (cur_rows, cur_cols) = self.sheet_dimensions(sheet).unwrap_or((0, 0));
        let target_rows = cur_rows.max(max_row);
        let target_cols = cur_cols.max(max_col);
        let limits = self.engine.workbook_load_limits();
        if target_rows > limits.max_sheet_rows {
            return Err(IoError::Backend {
                backend: "workbook".to_string(),
                message: format!(
                    "write extends sheet {sheet} to {target_rows} rows, which exceeds the configured write row budget of {}",
                    limits.max_sheet_rows
                ),
            });
        }
        if target_cols > limits.max_sheet_cols {
            return Err(IoError::Backend {
                backend: "workbook".to_string(),
                message: format!(
                    "write extends sheet {sheet} to {target_cols} columns, which exceeds the configured write column budget of {}",
                    limits.max_sheet_cols
                ),
            });
        }
        if written_cells as u64 > limits.max_sheet_logical_cells {
            return Err(IoError::Backend {
                backend: "workbook".to_string(),
                message: format!(
                    "write batch of {written_cells} cells on sheet {sheet} exceeds the configured write cell budget of {}",
                    limits.max_sheet_logical_cells
                ),
            });
        }
        Ok(())
    }

    fn mirror_value_to_overlay(&mut self, sheet: &str, row: u32, col: u32, value: &LiteralValue) {
        self.engine.mirror_value_to_overlay(sheet, row, col, value);
    }

    /// Non-calculating sheets omitted during loading, in no guaranteed order.
    pub fn sheet_import_diagnostics(&self) -> &[crate::traits::SheetImportDiagnostic] {
        &self.sheet_import_diagnostics
    }

    /// Non-fatal defined-name omissions recorded during load.
    pub fn name_import_diagnostics(&self) -> &[crate::traits::NameImportDiagnostic] {
        &self.name_import_diagnostics
    }

    // Sheets
    /// Calculation settings (`<calcPr>`) parsed from the loaded XLSX, if any.
    /// After construction the live engine config is the source of truth for
    /// the iterate settings; `calc_mode`/`full_calc_on_load` are retained here
    /// for save-time round-trip.
    pub fn loaded_calc_settings(&self) -> Option<&crate::traits::CalcSettings> {
        self.calc_settings.as_ref()
    }

    pub fn sheet_names(&self) -> Vec<String> {
        self.engine
            .sheet_store()
            .sheets
            .iter()
            .map(|s| s.name.as_ref().to_string())
            .collect()
    }
    /// Return (rows, cols) for a sheet if present in the Arrow store
    pub fn sheet_dimensions(&self, name: &str) -> Option<(u32, u32)> {
        self.engine
            .sheet_store()
            .sheet(name)
            .map(|s| (s.nrows, s.columns.len() as u32))
    }
    pub fn has_sheet(&self, name: &str) -> bool {
        self.engine.sheet_id(name).is_some()
    }
    pub fn add_sheet(&mut self, name: &str) -> Result<(), ExcelError> {
        let existed = self.has_sheet(name);
        let done = self.add_sheet_inner(name);
        if done.is_ok() && !existed {
            self.invalidate_preserving(|| format!("sheet \"{name}\" was added"));
        }
        done
    }

    fn add_sheet_inner(&mut self, name: &str) -> Result<(), ExcelError> {
        self.engine.add_sheet(name)?;
        self.ensure_arrow_sheet_capacity(name, 0, 0);
        Ok(())
    }
    pub fn duplicate_sheet(&mut self, source: &str, new_name: &str) -> Result<(), ExcelError> {
        let done = self.duplicate_sheet_inner(source, new_name);
        if done.is_ok() {
            self.invalidate_preserving(|| {
                format!("sheet \"{source}\" was duplicated as \"{new_name}\"")
            });
        }
        done
    }

    fn duplicate_sheet_inner(&mut self, source: &str, new_name: &str) -> Result<(), ExcelError> {
        self.engine.duplicate_sheet(source, new_name)?;
        self.invalidate_history_for_unjournaled_mutation();
        Ok(())
    }
    pub fn delete_sheet(&mut self, name: &str) -> Result<(), ExcelError> {
        let done = self.delete_sheet_inner(name);
        if done.is_ok() {
            self.invalidate_preserving(|| format!("sheet \"{name}\" was deleted"));
        }
        done
    }

    fn delete_sheet_inner(&mut self, name: &str) -> Result<(), ExcelError> {
        if let Some(id) = self.engine.sheet_id(name) {
            self.engine.remove_sheet(id)?;
        }
        self.engine.clear_staged_formulas_for_sheet(name);
        // Remove from Arrow store as well
        self.engine
            .sheet_store_mut()
            .sheets
            .retain(|s| s.name.as_ref() != name);
        self.invalidate_history_for_unjournaled_mutation();
        Ok(())
    }
    /// Give the workbook the path `CELL("filename")` reports, as
    /// [`Engine::set_workbook_path`](formualizer_eval::engine::Engine::set_workbook_path).
    /// Opening a file never sets it, so that where a file is stored reaches
    /// calculation results only when the host decides it should.
    pub fn set_workbook_path(&mut self, path: Option<String>) {
        self.engine.set_workbook_path(path);
        self.preserving_dirty();
    }
    pub fn rename_sheet(&mut self, old: &str, new: &str) -> Result<(), ExcelError> {
        let done = self.rename_sheet_inner(old, new);
        if done.is_ok() {
            self.invalidate_preserving(|| format!("sheet \"{old}\" was renamed to \"{new}\""));
        }
        done
    }

    fn rename_sheet_inner(&mut self, old: &str, new: &str) -> Result<(), ExcelError> {
        if let Some(id) = self.engine.sheet_id(old) {
            self.engine.rename_sheet(id, new)?;
        }
        self.engine.rename_staged_formula_sheet(old, new);
        if let Some(asheet) = self.engine.sheet_store_mut().sheet_mut(old) {
            asheet.name = std::sync::Arc::<str>::from(new);
        }
        self.invalidate_history_for_unjournaled_mutation();
        Ok(())
    }

    // Cells
    pub fn set_value(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        value: LiteralValue,
    ) -> Result<(), IoError> {
        let coord = validate_excel_coord(sheet, row, col)?;
        // No cell holds NaN or an infinity: store them as #NUM!, as the
        // loaders do.
        let value = value.finite_or_num_error();
        reject_cached_external_sheet(sheet)?;
        #[cfg(feature = "xlsx-recalc")]
        if self.preserving_live() {
            return self.preserving_literals("set_value", sheet, vec![(row, col, value)]);
        }
        self.enforce_write_limits(sheet, row, col, 1)?;
        #[cfg(feature = "xlsx-recalc")]
        if !self.refused_external_formulas.is_empty() {
            self.refused_external_formulas
                .remove(&(sheet.to_string(), row, col));
        }
        // Opt-in: re-sending a value the cell already holds is a no-op end to
        // end. Nothing is journalled, no dependent is dirtied and history is kept.
        // See `Engine::is_unchanged_literal_write` for the exact conditions.
        if self
            .engine
            .is_unchanged_literal_write(sheet, row, col, &value)
        {
            return Ok(());
        }
        self.ensure_arrow_sheet_capacity(sheet, row as usize, col as usize);
        let staged_before = self
            .enable_changelog
            .then(|| self.staged_formula_cell(sheet, row, col));
        if self.enable_changelog {
            // Use VertexEditor with logging for graph, then mirror overlay and mark edited
            let sheet_id = self
                .engine
                .sheet_id(sheet)
                .unwrap_or_else(|| self.engine.add_sheet(sheet).expect("add sheet"));
            let cell = formualizer_eval::reference::CellRef::new(sheet_id, coord);

            // In Arrow-canonical mode, the graph value cache is disabled, so we must capture
            // the old state from Arrow truth for undo/redo.
            let old_value = self.engine.get_cell_value(sheet, row, col);
            let old_formula = self
                .engine
                .get_cell(sheet, row, col)
                .and_then(|(ast, _)| ast);

            self.engine
                .edit_with_logger(&mut self.log, |editor| {
                    editor.set_cell_value_with_old_state(
                        cell,
                        value.clone(),
                        old_value,
                        old_formula,
                    );
                })
                .map_err(|e| IoError::from_backend("editor", e))?;
            self.sync_spill_action_history();

            self.mirror_value_to_overlay(sheet, row, col, &value);
            self.engine.clear_staged_formula_text(sheet, row, col);
            if let Some(before) = staged_before {
                self.record_staged_formula_cell_change(sheet, row, col, before, None);
            }
            self.on_forward_logged_mutation();
            self.engine.mark_data_edited();
            Ok(())
        } else {
            self.engine
                .set_cell_value(sheet, row, col, value)
                .map_err(IoError::Engine)?;
            self.engine.clear_staged_formula_text(sheet, row, col);
            self.invalidate_history_for_unjournaled_mutation();
            Ok(())
        }
    }

    // Empty table bodies need successful graph admission before materialization,
    // including without a changelog.
    fn formula_needs_graph_edit(&mut self, sheet: &str, row: u32, col: u32) -> bool {
        self.engine.cell_in_empty_table(sheet, row, col)
            || self.formula_needs_spill_history(sheet, row, col)
    }

    /// Eagerly fold any newly-cleared spill projection cells from the open
    /// compound action into `spill_action_history` without reading or expanding
    /// `ChangeLog::events()`. `ChangeLog` captures these cells before retention
    /// cap eviction can drop the `SpillCleared` event mid-action.
    fn sync_spill_action_history(&mut self) {
        if !self.enable_changelog || self.log.compound_depth() == 0 {
            return;
        }
        let revision = self.log.spill_clear_revision();
        if self.spill_action_history.spill_clear_revision == revision {
            return;
        }
        let cleared = self.log.drain_open_compound_spill_cleared();
        self.spill_action_history.cells.extend(cleared);
        self.spill_action_history.next_seq = self.log.next_seq();
        self.spill_action_history.spill_clear_revision = revision;
    }

    // Projection edits need graph history even in deferred mode. Also cover
    // later cells in the same action after its first edit cleared the spill.
    fn formula_needs_spill_history(&mut self, sheet: &str, row: u32, col: u32) -> bool {
        if !self.enable_changelog {
            return false;
        }
        if self.engine.cell_has_spill_projection(sheet, row, col) {
            return true;
        }
        if self.log.compound_depth() == 0 {
            return false;
        }
        self.sync_spill_action_history();
        if self.spill_action_history.cells.is_empty() {
            return false;
        }
        let Some(sheet_id) = self.engine.sheet_id(sheet) else {
            return false;
        };
        let cell = formualizer_eval::reference::CellRef::new(
            sheet_id,
            formualizer_eval::reference::Coord::from_excel(row, col, true, true),
        );
        self.spill_action_history.cells.contains(&cell)
    }

    pub fn set_formula(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        formula: &str,
    ) -> Result<(), IoError> {
        let coord = validate_excel_coord(sheet, row, col)?;
        reject_cached_external_sheet(sheet)?;
        self.refuse_on_preserving("formula edit", || format!("{sheet}!R{row}C{col}"))?;
        self.enforce_write_limits(sheet, row, col, 1)?;
        #[cfg(feature = "xlsx-recalc")]
        if !self.refused_external_formulas.is_empty() {
            self.refused_external_formulas
                .remove(&(sheet.to_string(), row, col));
        }
        self.ensure_arrow_sheet_capacity(sheet, row as usize, col as usize);
        let staged_before = self
            .enable_changelog
            .then(|| self.staged_formula_cell(sheet, row, col));
        if self.engine.config.defer_graph_building {
            if self.engine.get_cell(sheet, row, col).is_some()
                || self.formula_needs_graph_edit(sheet, row, col)
            {
                let with_eq = if formula.starts_with('=') {
                    formula.to_string()
                } else {
                    format!("={formula}")
                };
                let ast = formualizer_parse::parser::parse(&with_eq)
                    .map_err(|e| IoError::from_backend("parser", e))?;
                if self.enable_changelog {
                    let sheet_id = self
                        .engine
                        .sheet_id(sheet)
                        .unwrap_or_else(|| self.engine.add_sheet(sheet).expect("add sheet"));
                    let cell = formualizer_eval::reference::CellRef::new(sheet_id, coord);

                    let old_value = self.engine.get_cell_value(sheet, row, col);
                    let old_formula = self.engine.get_cell(sheet, row, col).and_then(|(a, _)| a);

                    self.engine
                        .edit_with_logger(&mut self.log, |editor| {
                            editor.try_set_cell_formula_with_old_state(
                                cell,
                                ast,
                                old_value,
                                old_formula,
                            )
                        })
                        .map_err(|e| IoError::from_backend("editor", e))?
                        .map_err(IoError::Engine)?;
                    self.sync_spill_action_history();

                    self.engine.clear_staged_formula_text(sheet, row, col);
                    if let Some(before) = staged_before {
                        self.record_staged_formula_cell_change(sheet, row, col, before, None);
                    }
                    self.on_forward_logged_mutation();
                    self.engine.mark_data_edited();
                    Ok(())
                } else {
                    self.engine
                        .set_cell_formula(sheet, row, col, ast)
                        .map_err(IoError::Engine)?;
                    self.engine.clear_staged_formula_text(sheet, row, col);
                    self.invalidate_history_for_unjournaled_mutation();
                    Ok(())
                }
            } else {
                self.engine
                    .stage_formula_text(sheet, row, col, formula.to_string());
                if let Some(before) = staged_before {
                    let after = self.staged_formula_cell(sheet, row, col);
                    self.record_staged_formula_cell_change(sheet, row, col, before, after);
                    self.on_forward_logged_mutation();
                } else {
                    self.invalidate_history_for_unjournaled_mutation();
                }
                Ok(())
            }
        } else {
            let with_eq = if formula.starts_with('=') {
                formula.to_string()
            } else {
                format!("={formula}")
            };
            let ast = formualizer_parse::parser::parse(&with_eq)
                .map_err(|e| IoError::from_backend("parser", e))?;
            if self.enable_changelog {
                let sheet_id = self
                    .engine
                    .sheet_id(sheet)
                    .unwrap_or_else(|| self.engine.add_sheet(sheet).expect("add sheet"));
                let cell = formualizer_eval::reference::CellRef::new(sheet_id, coord);
                self.engine
                    .edit_with_logger(&mut self.log, |editor| {
                        editor.try_set_cell_formula(cell, ast)
                    })
                    .map_err(|e| IoError::from_backend("editor", e))?
                    .map_err(IoError::Engine)?;
                self.sync_spill_action_history();
                self.engine.clear_staged_formula_text(sheet, row, col);
                if let Some(before) = staged_before {
                    self.record_staged_formula_cell_change(sheet, row, col, before, None);
                }
                self.on_forward_logged_mutation();
                self.engine.mark_data_edited();
                Ok(())
            } else {
                self.engine
                    .set_cell_formula(sheet, row, col, ast)
                    .map_err(IoError::Engine)?;
                self.engine.clear_staged_formula_text(sheet, row, col);
                self.invalidate_history_for_unjournaled_mutation();
                Ok(())
            }
        }
    }

    pub fn set_row_hidden(&mut self, sheet: &str, row: u32, hidden: bool) -> Result<(), IoError> {
        let done = self.set_row_hidden_inner(sheet, row, hidden);
        if done.is_ok() {
            self.invalidate_preserving(|| {
                format!(
                    "row {row} of sheet \"{sheet}\" was {}",
                    if hidden { "hidden" } else { "shown" }
                )
            });
        }
        done
    }

    fn set_row_hidden_inner(&mut self, sheet: &str, row: u32, hidden: bool) -> Result<(), IoError> {
        if self.enable_changelog {
            self.action("set_row_hidden", |tx| tx.set_row_hidden(sheet, row, hidden))
        } else {
            self.engine
                .set_row_hidden(sheet, row, hidden, RowVisibilitySource::Manual)
                .map_err(|e| IoError::from_backend("editor", e))?;
            self.invalidate_history_for_unjournaled_mutation();
            Ok(())
        }
    }

    pub fn set_rows_hidden(
        &mut self,
        sheet: &str,
        start_row: u32,
        end_row: u32,
        hidden: bool,
    ) -> Result<(), IoError> {
        let done = self.set_rows_hidden_inner(sheet, start_row, end_row, hidden);
        if done.is_ok() {
            self.invalidate_preserving(|| {
                format!(
                    "rows {start_row} to {end_row} of sheet \"{sheet}\" were {}",
                    if hidden { "hidden" } else { "shown" }
                )
            });
        }
        done
    }

    fn set_rows_hidden_inner(
        &mut self,
        sheet: &str,
        start_row: u32,
        end_row: u32,
        hidden: bool,
    ) -> Result<(), IoError> {
        if self.enable_changelog {
            self.action("set_rows_hidden", |tx| {
                tx.set_rows_hidden(sheet, start_row, end_row, hidden)
            })
        } else {
            self.engine
                .set_rows_hidden(
                    sheet,
                    start_row,
                    end_row,
                    hidden,
                    RowVisibilitySource::Manual,
                )
                .map_err(|e| IoError::from_backend("editor", e))?;
            self.invalidate_history_for_unjournaled_mutation();
            Ok(())
        }
    }

    pub fn is_row_hidden(&self, sheet: &str, row: u32) -> Result<bool, IoError> {
        self.engine
            .is_row_hidden(sheet, row, Some(RowVisibilitySource::Manual))
            .ok_or_else(|| IoError::Backend {
                backend: "workbook".to_string(),
                message: format!("Unknown sheet: {sheet}"),
            })
    }

    pub fn get_value(&self, sheet: &str, row: u32, col: u32) -> Option<LiteralValue> {
        self.engine.get_cell_value(sheet, row, col)
    }

    /// [`Self::get_value`] under an explicit temporal egress policy instead
    /// of the workbook's configured one, for this read only.
    ///
    /// Like [`Self::set_temporal_egress`], native egress is refused on a
    /// source-preserving workbook while its source is attached: such a
    /// workbook reads dates and times as serial numbers (an XLSX cache is a
    /// serial), and a per-read override must not contradict that.
    /// `TemporalEgress::Serial` is always accepted.
    pub fn get_value_with_temporal_egress(
        &self,
        sheet: &str,
        row: u32,
        col: u32,
        policy: formualizer_eval::engine::TemporalEgress,
    ) -> Result<Option<LiteralValue>, IoError> {
        if policy == formualizer_eval::engine::TemporalEgress::Native {
            self.refuse_on_preserving("native temporal egress", || {
                "dates and times are read as serial numbers".into()
            })?;
        }
        Ok(self
            .engine
            .get_cell_value_with_temporal_egress(sheet, row, col, policy))
    }

    /// Linked workbook indices whose cached values were loaded (never refreshed).
    #[cfg(feature = "xlsx-recalc")]
    pub fn cached_external_link_indices(&self) -> &[usize] {
        &self.cached_external_link_indices
    }

    /// The loader-built data-table call stored at the cell, if any. Staged or
    /// refused text is never one, whatever it says: only the stored AST
    /// carries the internal name.
    #[cfg(feature = "xlsx-recalc")]
    pub(crate) fn stored_data_table_call(
        &self,
        sheet: &str,
        row: u32,
        col: u32,
    ) -> Option<formualizer_parse::ASTNode> {
        if self
            .refused_external_formulas
            .contains_key(&(sheet.to_string(), row, col))
            || self
                .engine
                .get_staged_formula_text(sheet, row, col)
                .is_some()
        {
            return None;
        }
        let ast = self.engine.get_cell(sheet, row, col)?.0?;
        crate::xlsx::data_table::is_call(&ast).then_some(ast)
    }

    pub fn get_formula(&self, sheet: &str, row: u32, col: u32) -> Option<String> {
        // A source-preserving workbook reports what the file says: the engine
        // holds the text it evaluates, which can differ.
        #[cfg(feature = "xlsx-recalc")]
        match self
            .preserving
            .as_deref()
            .map(|sink| sink.source_formula(sheet, row, col))
        {
            Some(SourceFormula::Text(text)) => return Some(text),
            Some(SourceFormula::Literal) => return None,
            _ => {}
        }
        #[cfg(feature = "xlsx-recalc")]
        if let Some(text) = self
            .refused_external_formulas
            .get(&(sheet.to_string(), row, col))
        {
            return Some(format!("={}", text.trim_start_matches('=')));
        }
        if let Some(s) = self.engine.get_staged_formula_text(sheet, row, col) {
            return Some(s);
        }
        let ast = self.engine.get_cell(sheet, row, col)?.0?;
        // A loaded data-table cell shows its call under a name that parses;
        // writing that text back to the same cell keeps the data table.
        #[cfg(feature = "xlsx-recalc")]
        let ast = crate::xlsx::data_table::display_ast(ast);
        Some(formualizer_parse::pretty::canonical_formula(&ast))
    }

    // Ranges
    /// Read a rectangle of values as dense rows, empty cells included.
    ///
    /// The rectangle is charged against the engine's materialized-cell budget
    /// (`evaluation_budgets.scratch.materialized_array_cells`, 2^24 cells by
    /// default). A larger one is not read: the result is a single `#NUM!`
    /// cell, where it used to be an allocation of the whole rectangle (the
    /// full grid is 17 billion cells). [`Self::try_read_range`] reports the
    /// same refusal as an error.
    pub fn read_range(&self, addr: &RangeAddress) -> Vec<Vec<LiteralValue>> {
        self.read_range_bounded(addr)
            .unwrap_or_else(|error| vec![vec![LiteralValue::Error(error)]])
    }
    /// [`Self::read_range`], with a rectangle over the materialized-cell
    /// budget refused as [`IoError::Engine`] (`#NUM!`).
    pub fn try_read_range(&self, addr: &RangeAddress) -> Result<Vec<Vec<LiteralValue>>, IoError> {
        self.read_range_bounded(addr).map_err(IoError::Engine)
    }
    fn read_range_bounded(
        &self,
        addr: &RangeAddress,
    ) -> Result<Vec<Vec<LiteralValue>>, formualizer_common::ExcelError> {
        self.engine.try_get_range_values(
            &addr.sheet,
            addr.start_row,
            addr.start_col,
            addr.end_row,
            addr.end_col,
        )
    }
    pub fn write_range(
        &mut self,
        sheet: &str,
        _start: (u32, u32),
        mut cells: BTreeMap<(u32, u32), crate::traits::CellData>,
    ) -> Result<(), IoError> {
        for &(r, c) in cells.keys() {
            validate_excel_coord(sheet, r, c)?;
        }
        reject_cached_external_sheet(sheet)?;
        #[cfg(feature = "xlsx-recalc")]
        if self.preserving_live() {
            if let Some((&(row, col), _)) = cells.iter().find(|(_, d)| d.formula.is_some()) {
                return self
                    .refuse_on_preserving("formula edit", || format!("{sheet}!R{row}C{col}"));
            }
            let literals = cells
                .into_iter()
                .filter_map(|((row, col), d)| Some((row, col, d.value?.finite_or_num_error())))
                .collect();
            return self.preserving_literals("write_range", sheet, literals);
        }
        if !cells.is_empty() {
            let max_row = cells.keys().map(|&(r, _)| r).max().unwrap_or(0);
            let max_col = cells.keys().map(|&(_, c)| c).max().unwrap_or(0);
            self.enforce_write_limits(sheet, max_row, max_col, cells.len())?;
        }
        finite_cell_values(&mut cells);
        // Deferred-dirty scope: one multi-source propagation for the whole
        // batch instead of a full BFS per cell (see Engine::begin_deferred_dirty).
        // The unconditional end_deferred_dirty below flushes on every exit
        // path, including the `?` error returns inside the inner body.
        self.engine.begin_deferred_dirty();
        let wb_ptr: *mut Workbook = self;
        let _dirty_guard = WorkbookDeferredDirtyGuard {
            wb: wb_ptr,
            _marker: std::marker::PhantomData,
        };
        unsafe { &mut *wb_ptr }.write_range_inner(sheet, _start, cells)
    }

    fn write_range_inner(
        &mut self,
        sheet: &str,
        _start: (u32, u32),
        cells: BTreeMap<(u32, u32), crate::traits::CellData>,
    ) -> Result<(), IoError> {
        #[cfg(feature = "xlsx-recalc")]
        if !self.refused_external_formulas.is_empty() {
            for (&(r, c), d) in &cells {
                if d.value.is_some() || d.formula.is_some() {
                    self.refused_external_formulas
                        .remove(&(sheet.to_string(), r, c));
                }
            }
        }
        let mut cells = cells;
        if self.engine.config.skip_unchanged_literal_writes {
            // Value-only cells that already hold their value contribute no
            // graph edit, no journal entry and no dirty mark.
            cells.retain(|&(r, c), d| match d {
                crate::traits::CellData {
                    value: Some(v),
                    formula: None,
                    style: None,
                } => !self.engine.is_unchanged_literal_write(sheet, r, c, v),
                _ => true,
            });
            if cells.is_empty() {
                return Ok(());
            }
        }
        if self.enable_changelog {
            let sheet_id = self
                .engine
                .sheet_id(sheet)
                .unwrap_or_else(|| self.engine.add_sheet(sheet).expect("add sheet"));
            let defer_graph_building = self.engine.config.defer_graph_building
                && !cells.iter().any(|(&(r, c), d)| {
                    d.formula.is_some() && self.formula_needs_graph_edit(sheet, r, c)
                });

            // Capture per-cell old state from Arrow truth BEFORE applying the bulk edit.
            // In canonical mode the graph value cache is empty, so the editor cannot see
            // old values itself; we pass the captured state through to the editor so it
            // lands on the ChangeLog events directly (no post-hoc log scan).
            // `staged_before` is the cell's staged formula text prior to the edit, used to
            // record a per-cell staged-formula delta for undo/redo (see #126).
            #[allow(clippy::type_complexity)]
            let mut items: Vec<(
                u32,
                u32,
                crate::traits::CellData,
                formualizer_eval::reference::CellRef,
                Option<LiteralValue>,
                Option<formualizer_parse::ASTNode>,
                Option<String>,
            )> = Vec::with_capacity(cells.len());
            for ((r, c), d) in cells.into_iter() {
                let cell = formualizer_eval::reference::CellRef::new(
                    sheet_id,
                    formualizer_eval::reference::Coord::from_excel(r, c, true, true),
                );
                let old_value = self.engine.get_cell_value(sheet, r, c);
                let old_formula = self.engine.get_cell(sheet, r, c).and_then(|(ast, _)| ast);
                let staged_before = self.staged_formula_cell(sheet, r, c);
                items.push((r, c, d, cell, old_value, old_formula, staged_before));
            }

            let mut overlay_ops: Vec<(u32, u32, LiteralValue)> = Vec::new();
            let mut staged_forms: Vec<(u32, u32, String)> = Vec::new();

            // Clear logged redo and any prior action-journal stacks before the first
            // logged write so a partial failure cannot leave stale history behind (B4).
            if !items.is_empty() {
                self.on_forward_logged_mutation();
            }

            self.engine
                .edit_with_logger(&mut self.log, |editor| -> Result<(), IoError> {
                    for (r, c, d, cell, old_value, old_formula, _staged_before) in items.iter() {
                        // Old state captured from Arrow truth rides on the cell's
                        // LAST graph edit of this batch item (matching the historical
                        // patch-last-event semantics): the formula edit when one goes
                        // through the editor, otherwise the value edit.
                        let formula_via_editor = d.formula.is_some() && !defer_graph_building;
                        if let Some(v) = d.value.clone() {
                            if formula_via_editor {
                                editor.set_cell_value(*cell, v.clone());
                            } else {
                                editor.set_cell_value_with_old_state(
                                    *cell,
                                    v.clone(),
                                    old_value.clone(),
                                    old_formula.clone(),
                                );
                            }
                            // If a formula is also being set for this cell, do not mirror the
                            // provided value into the delta overlay. In Arrow-truth mode that
                            // would mask the computed formula result.
                            if d.formula.is_none() {
                                overlay_ops.push((*r, *c, v));
                            }
                        }
                        if let Some(f) = d.formula.as_ref() {
                            if defer_graph_building {
                                staged_forms.push((*r, *c, f.clone()));
                            } else {
                                let with_eq = if f.starts_with('=') {
                                    f.clone()
                                } else {
                                    format!("={f}")
                                };
                                let ast = formualizer_parse::parser::parse(&with_eq)
                                    .map_err(|e| IoError::from_backend("parser", e))?;
                                editor
                                    .try_set_cell_formula_with_old_state(
                                        *cell,
                                        ast,
                                        old_value.clone(),
                                        old_formula.clone(),
                                    )
                                    .map_err(IoError::Engine)?;
                            }
                        }
                    }
                    Ok(())
                })
                .map_err(|e| IoError::from_backend("editor", e))??;
            self.sync_spill_action_history();

            for (r, c, v) in overlay_ops {
                self.mirror_value_to_overlay(sheet, r, c, &v);
            }
            for (r, c, d, _cell, _old_value, _old_formula, _staged_before) in &items {
                if d.formula.is_none() && d.value.is_some() {
                    self.engine.clear_staged_formula_text(sheet, *r, *c);
                }
                if d.formula.is_some() && !defer_graph_building {
                    self.engine.clear_staged_formula_text(sheet, *r, *c);
                }
            }
            for (r, c, f) in staged_forms {
                self.engine.stage_formula_text(sheet, r, c, f);
            }
            // Record a per-cell staged-formula delta for every touched cell whose
            // staged state changed (see #126: avoids O(N^2) full snapshots).
            for (r, c, _d, _cell, _old_value, _old_formula, staged_before) in &items {
                let after = self.staged_formula_cell(sheet, *r, *c);
                if *staged_before != after {
                    self.record_staged_formula_cell_change(
                        sheet,
                        *r,
                        *c,
                        staged_before.clone(),
                        after,
                    );
                }
            }
            self.engine.mark_data_edited();
            Ok(())
        } else {
            // Invalidate before the first write so a mid-batch `?` error after a
            // committed prefix cannot leave stale undo/redo stacks intact (B4).
            if !cells.is_empty() {
                self.invalidate_history_for_unjournaled_mutation();
            }
            for ((r, c), d) in cells.into_iter() {
                if let Some(v) = d.value.clone() {
                    self.engine
                        .set_cell_value(sheet, r, c, v)
                        .map_err(IoError::Engine)?;
                }
                if let Some(f) = d.formula.as_ref() {
                    if self.engine.config.defer_graph_building
                        && !self.formula_needs_graph_edit(sheet, r, c)
                    {
                        self.engine.stage_formula_text(sheet, r, c, f.clone());
                    } else {
                        let with_eq = if f.starts_with('=') {
                            f.clone()
                        } else {
                            format!("={f}")
                        };
                        let ast = formualizer_parse::parser::parse(&with_eq)
                            .map_err(|e| IoError::from_backend("parser", e))?;
                        self.engine
                            .set_cell_formula(sheet, r, c, ast)
                            .map_err(IoError::Engine)?;
                        self.engine.clear_staged_formula_text(sheet, r, c);
                    }
                } else if d.value.is_some() {
                    self.engine.clear_staged_formula_text(sheet, r, c);
                }
            }
            Ok(())
        }
    }

    /// Whether a logged bulk write of `written_cells` fits inside the configured
    /// `history_limit` without evicting its own (or an enclosing caller's)
    /// `CompoundStart` marker.
    fn bulk_write_fits_history(&self, written_cells: usize) -> bool {
        if !self.enable_changelog {
            return false;
        }
        let Some(limit) = self.history_limit() else {
            return true;
        };
        let depth = self.log.compound_depth();
        let needed = if depth == 0 {
            written_cells.saturating_add(2)
        } else {
            let existing = self.log.last_group_indices().len();
            if existing == 0 {
                return false;
            }
            existing.saturating_add(written_cells).saturating_add(depth)
        };
        needed <= limit
    }

    /// Whether a bulk write can be dropped: the option is on and every cell
    /// already holds the plain literal the batch sends.
    fn is_unchanged_batch(
        &mut self,
        sheet: &str,
        cells: impl IntoIterator<Item = LoggedBulkItem>,
    ) -> bool {
        self.engine.config.skip_unchanged_literal_writes
            && cells
                .into_iter()
                .all(|(r, c, v, fmt)| self.is_unchanged_bulk_cell(sheet, r, c, &v, fmt))
    }

    fn is_unchanged_bulk_cell(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        value: &LiteralValue,
        format: Option<crate::FormatId>,
    ) -> bool {
        // The write would replace a refused formula with this literal.
        #[cfg(feature = "xlsx-recalc")]
        if !self.refused_external_formulas.is_empty()
            && self
                .refused_external_formulas
                .contains_key(&(sheet.to_string(), row, col))
        {
            return false;
        }
        format.is_none_or(|f| f == crate::FormatId::GENERAL)
            && self
                .engine
                .is_unchanged_literal_write(sheet, row, col, value)
    }

    // Batch set values in a rectangle starting at (start_row,start_col)
    pub fn set_values(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        rows: &[Vec<LiteralValue>],
    ) -> Result<crate::WriteRangeReport, IoError> {
        validate_excel_block(sheet, start_row, start_col, rows)?;
        reject_cached_external_sheet(sheet)?;
        let width = rows.iter().map(|r| r.len()).max().unwrap_or(0);
        let Some(last_row_idx) = rows.iter().rposition(|r| !r.is_empty()) else {
            return Ok(crate::WriteRangeReport::default());
        };
        if width == 0 {
            return Ok(crate::WriteRangeReport::default());
        }
        let first_row_idx = rows.iter().position(|r| !r.is_empty()).unwrap_or(0);
        let end_row = start_row.saturating_add(last_row_idx as u32);
        let end_col = start_col.saturating_add((width - 1) as u32);
        let written_cells: usize = rows[..=last_row_idx].iter().map(Vec::len).sum();
        #[cfg(feature = "xlsx-recalc")]
        if self.preserving_live() {
            let mut literals = Vec::with_capacity(written_cells);
            for (ri, rvals) in rows[..=last_row_idx].iter().enumerate() {
                for (ci, value) in rvals.iter().enumerate() {
                    literals.push((
                        start_row + ri as u32,
                        start_col + ci as u32,
                        value.clone().finite_or_num_error(),
                    ));
                }
            }
            self.preserving_literals("set_values", sheet, literals)?;
            return Ok(crate::WriteRangeReport {
                start_row: start_row + first_row_idx as u32,
                start_col,
                end_row,
                end_col,
                history_cleared: false,
            });
        }
        self.enforce_write_limits(sheet, end_row, end_col, written_cells)?;

        // Q2 changelog policy: when changelog is enabled and batch fits within
        // history_limit (or history_limit is unbounded), execute the logged
        // single-compound path; when oversized or changelog is disabled, run the
        // fast unified engine region-write primitive and clear history.
        let use_logged_path = self.bulk_write_fits_history(written_cells);

        if use_logged_path {
            self.engine.begin_deferred_dirty();
            let wb_ptr: *mut Workbook = self;
            let _dirty_guard = WorkbookDeferredDirtyGuard {
                wb: wb_ptr,
                _marker: std::marker::PhantomData,
            };
            unsafe { &mut *wb_ptr }.set_values_logged_inner(sheet, start_row, start_col, rows)?;
            Ok(crate::WriteRangeReport {
                start_row: start_row + first_row_idx as u32,
                start_col,
                end_row,
                end_col,
                history_cleared: false,
            })
        } else {
            let cells = rows[..=last_row_idx]
                .iter()
                .enumerate()
                .flat_map(|(ri, rvals)| {
                    rvals.iter().enumerate().map(move |(ci, v)| {
                        let value = v.clone().finite_or_num_error();
                        (start_row + ri as u32, start_col + ci as u32, value, None)
                    })
                });
            if self.is_unchanged_batch(sheet, cells) {
                // Every cell already holds its value: nothing to write, and
                // history is left intact.
                return Ok(crate::WriteRangeReport {
                    start_row: start_row + first_row_idx as u32,
                    start_col,
                    end_row,
                    end_col,
                    history_cleared: false,
                });
            }
            let mut report = self
                .engine
                .set_region_values(sheet, start_row, start_col, rows)
                .map_err(IoError::Engine)?;
            #[cfg(feature = "xlsx-recalc")]
            if !self.refused_external_formulas.is_empty() {
                for (ri, rvals) in rows[..=last_row_idx].iter().enumerate() {
                    let r = start_row + ri as u32;
                    for ci in 0..rvals.len() {
                        let c = start_col + ci as u32;
                        self.refused_external_formulas
                            .remove(&(sheet.to_string(), r, c));
                    }
                }
            }
            let had_history = self.has_any_history();
            self.invalidate_history_for_unjournaled_mutation();
            report.history_cleared = self.enable_changelog || had_history;
            Ok(report)
        }
    }

    fn set_values_logged_inner(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        rows: &[Vec<LiteralValue>],
    ) -> Result<(), IoError> {
        let width = rows.iter().map(|r| r.len()).max().unwrap_or(0);
        if let Some(last_row_idx) = rows.iter().rposition(|r| !r.is_empty())
            && width > 0
        {
            let end_row = start_row.saturating_add(last_row_idx as u32);
            let end_col = start_col.saturating_add((width - 1) as u32);
            self.ensure_arrow_sheet_capacity(sheet, end_row as usize, end_col as usize);
        }

        #[cfg(feature = "xlsx-recalc")]
        if !self.refused_external_formulas.is_empty() {
            for (ri, rvals) in rows.iter().enumerate() {
                let r = start_row + ri as u32;
                for ci in 0..rvals.len() {
                    let c = start_col + ci as u32;
                    self.refused_external_formulas
                        .remove(&(sheet.to_string(), r, c));
                }
            }
        }

        let sheet_id = self
            .engine
            .sheet_id(sheet)
            .unwrap_or_else(|| self.engine.add_sheet(sheet).expect("add sheet"));

        #[allow(clippy::type_complexity)]
        let mut items: Vec<(
            u32,
            u32,
            LiteralValue,
            formualizer_eval::reference::CellRef,
            Option<LiteralValue>,
            Option<formualizer_parse::ASTNode>,
            Option<String>,
        )> = Vec::new();
        for (ri, rvals) in rows.iter().enumerate() {
            let r = start_row + ri as u32;
            for (ci, v) in rvals.iter().enumerate() {
                let c = start_col + ci as u32;
                let v = v.clone().finite_or_num_error();
                // Cells that already hold this value contribute no graph
                // edit, no journal entry and no dirty mark.
                if self.engine.is_unchanged_literal_write(sheet, r, c, &v) {
                    continue;
                }
                let cell = formualizer_eval::reference::CellRef::new(
                    sheet_id,
                    formualizer_eval::reference::Coord::from_excel(r, c, true, true),
                );
                let old_value = self.engine.get_cell_value(sheet, r, c);
                let old_formula = self.engine.get_cell(sheet, r, c).and_then(|(ast, _)| ast);
                let staged_before = self.staged_formula_cell(sheet, r, c);
                items.push((r, c, v, cell, old_value, old_formula, staged_before));
            }
        }

        if items.is_empty() && self.engine.config.skip_unchanged_literal_writes {
            // Every cell already held its value.
            return Ok(());
        }
        if !items.is_empty() {
            self.on_forward_logged_mutation();
        }
        let own_compound = !items.is_empty() && self.log.compound_depth() == 0;
        if own_compound {
            self.begin_action("batch: set values".to_string());
        }
        let edit_res = self.engine.edit_with_logger(&mut self.log, |editor| {
            for (_r, _c, v, cell, old_value, old_formula, _staged_before) in items.iter() {
                editor.set_cell_value_with_old_state(
                    *cell,
                    v.clone(),
                    old_value.clone(),
                    old_formula.clone(),
                );
            }
        });
        if let Err(e) = edit_res {
            if own_compound {
                self.end_action();
            }
            return Err(IoError::from_backend("editor", e));
        }
        self.sync_spill_action_history();

        for (r, c, v, _cell, _old_value, _old_formula, staged_before) in items {
            self.mirror_value_to_overlay(sheet, r, c, &v);
            self.engine.clear_staged_formula_text(sheet, r, c);
            if staged_before.is_some() {
                self.record_staged_formula_cell_change(sheet, r, c, staged_before, None);
            }
        }
        if own_compound {
            self.end_action();
        }
        self.engine.mark_data_edited();
        Ok(())
    }

    /// Apply a small, pre-validated list of `(row, col, value, explicit_format)` edits
    /// through the logged compound-action path (used when `enable_changelog` is enabled
    /// and the batch fits within `history_limit`).
    fn apply_logged_bulk_items(
        &mut self,
        sheet: &str,
        action_name: &str,
        max_row: u32,
        max_col: u32,
        mut entries: Vec<LoggedBulkItem>,
    ) -> Result<(), IoError> {
        if entries.is_empty() {
            return Ok(());
        }
        self.engine.begin_deferred_dirty();
        let wb_ptr: *mut Workbook = self;
        let _dirty_guard = WorkbookDeferredDirtyGuard {
            wb: wb_ptr,
            _marker: std::marker::PhantomData,
        };
        let this = unsafe { &mut *wb_ptr };
        this.ensure_arrow_sheet_capacity(sheet, max_row as usize, max_col as usize);

        #[cfg(feature = "xlsx-recalc")]
        if !this.refused_external_formulas.is_empty() {
            for &(r, c, _, _) in &entries {
                this.refused_external_formulas
                    .remove(&(sheet.to_string(), r, c));
            }
        }

        if this.engine.config.skip_unchanged_literal_writes {
            // Drop cells that already hold their value. The last write to a
            // repeated cell wins, so keep every write to it when any changes it.
            let mut changed = std::collections::HashSet::new();
            for (r, c, v, fmt) in &entries {
                if !this.is_unchanged_bulk_cell(sheet, *r, *c, v, *fmt) {
                    changed.insert((*r, *c));
                }
            }
            entries.retain(|(r, c, _, _)| changed.contains(&(*r, *c)));
            if entries.is_empty() {
                return Ok(());
            }
        }

        let sheet_id = this
            .engine
            .sheet_id(sheet)
            .unwrap_or_else(|| this.engine.add_sheet(sheet).expect("add sheet"));

        #[allow(clippy::type_complexity)]
        let mut items: Vec<(
            u32,
            u32,
            LiteralValue,
            Option<crate::FormatId>,
            formualizer_eval::reference::CellRef,
            Option<LiteralValue>,
            Option<formualizer_parse::ASTNode>,
            Option<String>,
        )> = Vec::with_capacity(entries.len());
        for (r, c, v, fmt) in entries {
            let cell = formualizer_eval::reference::CellRef::new(
                sheet_id,
                formualizer_eval::reference::Coord::from_excel(r, c, true, true),
            );
            let old_value = this.engine.get_cell_value(sheet, r, c);
            let old_formula = this.engine.get_cell(sheet, r, c).and_then(|(ast, _)| ast);
            let staged_before = this.staged_formula_cell(sheet, r, c);
            items.push((r, c, v, fmt, cell, old_value, old_formula, staged_before));
        }

        this.on_forward_logged_mutation();
        let own_compound = this.log.compound_depth() == 0;
        if own_compound {
            this.begin_action(action_name.to_string());
        }
        let edit_res = this.engine.edit_with_logger(&mut this.log, |editor| {
            for (_r, _c, v, _fmt, cell, old_value, old_formula, _staged_before) in items.iter() {
                editor.set_cell_value_with_old_state(
                    *cell,
                    v.clone(),
                    old_value.clone(),
                    old_formula.clone(),
                );
            }
        });
        if let Err(e) = edit_res {
            if own_compound {
                this.end_action();
            }
            return Err(IoError::from_backend("editor", e));
        }
        this.sync_spill_action_history();

        for (r, c, v, fmt, _cell, _old_value, _old_formula, staged_before) in items {
            this.mirror_value_to_overlay(sheet, r, c, &v);
            if let Some(explicit_fmt) = fmt.filter(|f| *f != crate::FormatId::GENERAL)
                && this.engine.config.arrow_storage_enabled
                && this.engine.config.delta_overlay_enabled
            {
                let row0 = r.saturating_sub(1) as usize;
                let col0 = c.saturating_sub(1) as usize;
                if let Some(asheet) = this.engine.sheet_store_mut().sheet_mut(sheet)
                    && let Some((ch_idx, in_off)) = asheet.chunk_of_row(row0)
                    && let Some(ch) = asheet.ensure_column_chunk_mut(col0, ch_idx)
                {
                    ch.overlay.set_format(in_off, Some(explicit_fmt));
                }
            }
            this.engine.clear_staged_formula_text(sheet, r, c);
            if staged_before.is_some() {
                this.record_staged_formula_cell_change(sheet, r, c, staged_before, None);
            }
        }
        if own_compound {
            this.end_action();
        }
        this.engine.mark_data_edited();
        Ok(())
    }

    /// Write dense, column-major typed columns starting at 1-based `(start_row, start_col)`.
    ///
    /// Row count is derived from the column buffers and all columns must have equal length.
    /// When `enable_changelog` is enabled and the batch fits within `history_limit`, executes
    /// as a single undoable compound action (`history_cleared = false`). Temporal
    /// [`ColumnData::Serial`] formats (`Date`, `DateTime`, `Time`, `Duration`) are journaled
    /// via their typed [`LiteralValue`] variants and survive undo/redo; custom non-temporal
    /// number formats on `Serial` columns are not journaled across undo/redo. When oversized
    /// or when changelog is disabled, executes through the unified bulk engine primitive,
    /// clears any retained history stacks, and reports `history_cleared` accurately.
    pub fn set_columns(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        columns: &[crate::ColumnData<'_>],
    ) -> Result<crate::WriteRangeReport, IoError> {
        validate_excel_coord(sheet, start_row, start_col)?;
        reject_cached_external_sheet(sheet)?;
        if columns.is_empty() {
            return Ok(crate::WriteRangeReport::default());
        }

        let nrows = columns[0].len();
        for (ci, col) in columns.iter().enumerate() {
            if col.len() != nrows {
                return Err(IoError::Engine(
                    ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                        "Column {ci} length ({}) does not match column 0 length ({nrows})",
                        col.len()
                    )),
                ));
            }
        }
        let ncols = columns.len();
        let written_cells = nrows.checked_mul(ncols).ok_or_else(|| {
            IoError::Engine(
                ExcelError::new(ExcelErrorKind::Value)
                    .with_message("Bulk column write cell count overflows"),
            )
        })?;

        if nrows > 0 {
            let row_span = u32::try_from(nrows - 1).map_err(|_| {
                IoError::Engine(
                    ExcelError::new(ExcelErrorKind::Ref)
                        .with_message("Column row count overflows grid"),
                )
            })?;
            let col_span = u32::try_from(ncols - 1).map_err(|_| {
                IoError::Engine(
                    ExcelError::new(ExcelErrorKind::Ref)
                        .with_message("Column count overflows grid"),
                )
            })?;
            let end_row = start_row.checked_add(row_span).ok_or_else(|| {
                IoError::Engine(
                    ExcelError::new(ExcelErrorKind::Ref)
                        .with_message("Column row extent overflows grid"),
                )
            })?;
            let end_col = start_col.checked_add(col_span).ok_or_else(|| {
                IoError::Engine(
                    ExcelError::new(ExcelErrorKind::Ref)
                        .with_message("Column extent overflows grid"),
                )
            })?;
            validate_excel_coord(sheet, end_row, end_col)?;
            #[cfg(feature = "xlsx-recalc")]
            if self.preserving_live() {
                let date_system = self.engine.config.date_system;
                let entries = decode_columns_for_logged_path(
                    start_row,
                    start_col,
                    columns,
                    date_system,
                    |fmt| {
                        formualizer_eval::traits::EvaluationContext::format_class(&self.engine, fmt)
                    },
                )?;
                let literals = entries
                    .into_iter()
                    .map(|(row, col, value, _)| (row, col, value))
                    .collect();
                self.preserving_literals("set_columns", sheet, literals)?;
                return Ok(crate::WriteRangeReport {
                    start_row,
                    start_col,
                    end_row,
                    end_col,
                    history_cleared: false,
                });
            }
            self.enforce_write_limits(sheet, end_row, end_col, written_cells)?;

            let fits_history = self.bulk_write_fits_history(written_cells);

            if fits_history {
                let date_system = self.engine.config.date_system;
                let entries = decode_columns_for_logged_path(
                    start_row,
                    start_col,
                    columns,
                    date_system,
                    |fmt| {
                        formualizer_eval::traits::EvaluationContext::format_class(&self.engine, fmt)
                    },
                )?;
                self.apply_logged_bulk_items(
                    sheet,
                    "batch: set columns",
                    end_row,
                    end_col,
                    entries,
                )?;
                return Ok(crate::WriteRangeReport {
                    start_row,
                    start_col,
                    end_row,
                    end_col,
                    history_cleared: false,
                });
            }
        }

        #[cfg(feature = "xlsx-recalc")]
        if self.preserving_live() {
            // No rows: every batch that writes a cell returned above.
            return Ok(crate::WriteRangeReport::default());
        }
        if nrows > 0 && self.engine.config.skip_unchanged_literal_writes {
            // A batch that does not decode is left for the write to reject.
            let date_system = self.engine.config.date_system;
            let entries =
                decode_columns_for_logged_path(start_row, start_col, columns, date_system, |fmt| {
                    formualizer_eval::traits::EvaluationContext::format_class(&self.engine, fmt)
                });
            if entries.is_ok_and(|entries| self.is_unchanged_batch(sheet, entries)) {
                return Ok(crate::WriteRangeReport {
                    start_row,
                    start_col,
                    end_row: start_row + (nrows - 1) as u32,
                    end_col: start_col + (ncols - 1) as u32,
                    history_cleared: false,
                });
            }
        }
        let bulk_cols: Vec<formualizer_eval::engine::BulkColumn<'_>> = columns
            .iter()
            .map(crate::ColumnData::as_bulk_column)
            .collect();
        let mut report = self
            .engine
            .set_region_columns(sheet, start_row, start_col, &bulk_cols)
            .map_err(IoError::Engine)?;

        if nrows > 0 {
            #[cfg(feature = "xlsx-recalc")]
            if !self.refused_external_formulas.is_empty() {
                for r in report.start_row..=report.end_row {
                    for c in report.start_col..=report.end_col {
                        self.refused_external_formulas
                            .remove(&(sheet.to_string(), r, c));
                    }
                }
            }
            let had_history = self.has_any_history();
            self.invalidate_history_for_unjournaled_mutation();
            report.history_cleared = self.enable_changelog || had_history;
        }
        Ok(report)
    }

    /// Write sparse point patches backed by the unified packed block format.
    ///
    /// Duplicate coordinates resolve deterministically in last-write-wins order.
    /// Follows the same Q2 changelog policy as [`Workbook::set_columns`].
    pub fn set_cells(
        &mut self,
        sheet: &str,
        batch: &crate::CellBatch<'_>,
    ) -> Result<crate::WriteRangeReport, IoError> {
        reject_cached_external_sheet(sheet)?;
        let n = batch.len();
        if batch.cols.len() != n {
            return Err(IoError::Engine(
                ExcelError::new(ExcelErrorKind::Value).with_message(format!(
                    "CellBatch: rows length ({n}) does not match cols length ({})",
                    batch.cols.len()
                )),
            ));
        }

        let mut min_row = u32::MAX;
        let mut max_row = 0u32;
        let mut min_col = u32::MAX;
        let mut max_col = 0u32;
        for i in 0..n {
            let r = batch.rows[i];
            let c = batch.cols[i];
            validate_excel_coord(sheet, r, c)?;
            min_row = min_row.min(r);
            max_row = max_row.max(r);
            min_col = min_col.min(c);
            max_col = max_col.max(c);
        }
        #[cfg(feature = "xlsx-recalc")]
        if self.preserving_live() {
            if n == 0 {
                return Ok(crate::WriteRangeReport::default());
            }
            let entries = decode_batch_for_logged_path(batch, self.engine.config.date_system)?;
            let literals = entries
                .into_iter()
                .map(|(row, col, value, _)| (row, col, value))
                .collect();
            self.preserving_literals("set_cells", sheet, literals)?;
            return Ok(crate::WriteRangeReport {
                start_row: min_row,
                start_col: min_col,
                end_row: max_row,
                end_col: max_col,
                history_cleared: false,
            });
        }
        if n > 0 {
            self.enforce_write_limits(sheet, max_row, max_col, n)?;
            let fits_history = self.bulk_write_fits_history(n);
            if fits_history {
                let date_system = self.engine.config.date_system;
                let entries = decode_batch_for_logged_path(batch, date_system)?;
                self.apply_logged_bulk_items(sheet, "batch: set cells", max_row, max_col, entries)?;
                return Ok(crate::WriteRangeReport {
                    start_row: min_row,
                    start_col: min_col,
                    end_row: max_row,
                    end_col: max_col,
                    history_cleared: false,
                });
            }
            // A batch that does not decode is left for the write to reject.
            if self.engine.config.skip_unchanged_literal_writes
                && decode_batch_for_logged_path(batch, self.engine.config.date_system)
                    .is_ok_and(|entries| self.is_unchanged_batch(sheet, entries))
            {
                return Ok(crate::WriteRangeReport {
                    start_row: min_row,
                    start_col: min_col,
                    end_row: max_row,
                    end_col: max_col,
                    history_cleared: false,
                });
            }
        }

        let mut report = self
            .engine
            .set_region_cells(sheet, batch)
            .map_err(IoError::Engine)?;

        if n > 0 {
            #[cfg(feature = "xlsx-recalc")]
            if !self.refused_external_formulas.is_empty() {
                for i in 0..n {
                    self.refused_external_formulas.remove(&(
                        sheet.to_string(),
                        batch.rows[i],
                        batch.cols[i],
                    ));
                }
            }
            let had_history = self.has_any_history();
            self.invalidate_history_for_unjournaled_mutation();
            report.history_cleared = self.enable_changelog || had_history;
        }
        Ok(report)
    }

    /// Stream Apache Arrow [`arrow_array::RecordBatch`] values into a worksheet one
    /// batch at a time starting at 1-based `(start_row, start_col)`.
    ///
    /// When `headers` is `true`, the schema field names are written into `start_row`
    /// and data rows begin at `start_row + 1`. Always copies into engine-owned
    /// chunk-aligned buffers.
    ///
    /// # Atomicity and history
    ///
    /// Atomicity is **per-batch, not across the entire stream**: each `RecordBatch` is
    /// validated and applied atomically via [`Workbook::set_columns`], but if a later
    /// batch fails (for example due to an iterator error, column-count mismatch, invalid
    /// UTF-8, or an `Int64`/`UInt64` outside `±2^53`), the optional header row and all
    /// previously committed batches remain written to the worksheet.
    ///
    /// When the changelog is enabled, the header row and each batch are recorded as
    /// separate undo steps unless wrapped in an enclosing [`Workbook::begin_action`] /
    /// [`Workbook::end_action`] (and subject to `history_limit`, reporting
    /// `history_cleared = true` if any step clears retained history).
    ///
    /// Available only when the opt-in `arrow` Cargo feature is enabled.
    #[cfg(feature = "arrow")]
    pub fn set_record_batches<I, E>(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        batches: I,
        headers: bool,
    ) -> Result<crate::WriteRangeReport, IoError>
    where
        I: IntoIterator<Item = Result<arrow_array::RecordBatch, E>>,
        E: std::fmt::Display,
    {
        validate_excel_coord(sheet, start_row, start_col)?;
        reject_cached_external_sheet(sheet)?;

        let date_system = self.engine.config.date_system;
        let mut next_row = start_row;
        let mut expected_ncols: Option<usize> = None;
        let mut wrote_headers = false;
        let mut combined: Option<crate::WriteRangeReport> = None;

        for batch_res in batches {
            let batch = batch_res.map_err(|err| IoError::Backend {
                backend: "arrow".to_string(),
                message: err.to_string(),
            })?;
            let schema = batch.schema();
            let ncols = schema.fields().len();
            if let Some(prev) = expected_ncols {
                if ncols != prev {
                    return Err(IoError::Backend {
                        backend: "arrow".to_string(),
                        message: format!(
                            "RecordBatch column count mismatch: expected {prev}, got {ncols}"
                        ),
                    });
                }
            } else {
                expected_ncols = Some(ncols);
            }

            if headers && !wrote_headers && ncols > 0 {
                let header_row: Vec<LiteralValue> = schema
                    .fields()
                    .iter()
                    .map(|f| LiteralValue::Text(f.name().clone()))
                    .collect();
                let hdr_report = self.set_values(sheet, start_row, start_col, &[header_row])?;
                combined = Some(hdr_report);
                next_row = start_row.checked_add(1).ok_or_else(|| {
                    IoError::Engine(
                        ExcelError::new(ExcelErrorKind::Ref)
                            .with_message("RecordBatch row extent overflows grid"),
                    )
                })?;
                wrote_headers = true;
            }

            if batch.num_rows() == 0 || ncols == 0 {
                continue;
            }

            let mut owned_cols = Vec::with_capacity(ncols);
            for (ci, field) in schema.fields().iter().enumerate() {
                let col_arr = batch.column(ci);
                owned_cols.push(crate::ColumnData::try_from_arrow_with_options(
                    col_arr.as_ref(),
                    date_system,
                    Some(field.name()),
                )?);
            }
            let col_views: Vec<crate::ColumnData<'_>> = owned_cols
                .iter()
                .map(crate::OwnedColumnData::as_column_data)
                .collect();
            let batch_report = self.set_columns(sheet, next_row, start_col, &col_views)?;
            next_row = next_row
                .checked_add(batch.num_rows() as u32)
                .ok_or_else(|| {
                    IoError::Engine(
                        ExcelError::new(ExcelErrorKind::Ref)
                            .with_message("RecordBatch row extent overflows grid"),
                    )
                })?;
            combined = Some(match combined {
                None => batch_report,
                Some(prev) => crate::WriteRangeReport {
                    start_row: prev.start_row.min(batch_report.start_row),
                    start_col: prev.start_col.min(batch_report.start_col),
                    end_row: prev.end_row.max(batch_report.end_row),
                    end_col: prev.end_col.max(batch_report.end_col),
                    history_cleared: prev.history_cleared || batch_report.history_cleared,
                },
            });
        }

        Ok(combined.unwrap_or_default())
    }

    /// Set formulas in a rectangle starting at `(start_row, start_col)`.
    /// In graph mode, an error may leave the successful prefix committed; this is
    /// not an atomic batch. Deferred mode stages text for validation at preparation.
    pub fn set_formulas(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        rows: &[Vec<String>],
    ) -> Result<(), IoError> {
        self.refuse_on_preserving("formula edit", || {
            format!("{sheet}!R{start_row}C{start_col} (set_formulas)")
        })?;
        validate_excel_block(sheet, start_row, start_col, rows)?;
        reject_cached_external_sheet(sheet)?;
        let width = rows.iter().map(|r| r.len()).max().unwrap_or(0);
        if let Some(last_row_idx) = rows.iter().rposition(|r| !r.is_empty())
            && width > 0
        {
            let end_row = start_row.saturating_add(last_row_idx as u32);
            let end_col = start_col.saturating_add((width - 1) as u32);
            let written_cells: usize = rows.iter().map(Vec::len).sum();
            self.enforce_write_limits(sheet, end_row, end_col, written_cells)?;
        }
        // Deferred-dirty scope: one multi-source propagation for the whole
        // batch instead of a full BFS per cell (see Engine::begin_deferred_dirty).
        // The unconditional end_deferred_dirty below flushes on every exit
        // path, including the `?` error returns inside the inner body.
        self.engine.begin_deferred_dirty();
        let wb_ptr: *mut Workbook = self;
        let _dirty_guard = WorkbookDeferredDirtyGuard {
            wb: wb_ptr,
            _marker: std::marker::PhantomData,
        };
        unsafe { &mut *wb_ptr }.set_formulas_inner(sheet, start_row, start_col, rows)
    }

    fn set_formulas_inner(
        &mut self,
        sheet: &str,
        start_row: u32,
        start_col: u32,
        rows: &[Vec<String>],
    ) -> Result<(), IoError> {
        // The extent comes from the cells the batch actually writes. Trailing
        // empty rows write nothing, so counting them reserves rows past the real
        // extent -- and for a batch anchored at the last grid row it reserves a
        // row that cannot exist, inflating the reported sheet dimensions.
        let width = rows.iter().map(|r| r.len()).max().unwrap_or(0);
        if let Some(last_row_idx) = rows.iter().rposition(|r| !r.is_empty())
            && width > 0
        {
            let end_row = start_row.saturating_add(last_row_idx as u32);
            let end_col = start_col.saturating_add((width - 1) as u32);
            self.ensure_arrow_sheet_capacity(sheet, end_row as usize, end_col as usize);
        }

        #[cfg(feature = "xlsx-recalc")]
        if !self.refused_external_formulas.is_empty() {
            for (ri, rforms) in rows.iter().enumerate() {
                let r = start_row + ri as u32;
                for ci in 0..rforms.len() {
                    let c = start_col + ci as u32;
                    self.refused_external_formulas
                        .remove(&(sheet.to_string(), r, c));
                }
            }
        }

        let needs_graph_edit = rows.iter().enumerate().any(|(ri, forms)| {
            forms.iter().enumerate().any(|(ci, _)| {
                self.formula_needs_graph_edit(sheet, start_row + ri as u32, start_col + ci as u32)
            })
        });
        if self.engine.config.defer_graph_building && !needs_graph_edit {
            // Per-cell staged-formula deltas (see #126). Capture each cell's prior
            // staged text before overwriting so undo/redo can replay precisely.
            let mut wrote_any = false;
            for (ri, rforms) in rows.iter().enumerate() {
                let r = start_row + ri as u32;
                for (ci, f) in rforms.iter().enumerate() {
                    let c = start_col + ci as u32;
                    let staged_before = self
                        .enable_changelog
                        .then(|| self.staged_formula_cell(sheet, r, c))
                        .flatten();
                    self.engine.stage_formula_text(sheet, r, c, f.clone());
                    if self.enable_changelog {
                        let after = self.staged_formula_cell(sheet, r, c);
                        self.record_staged_formula_cell_change(sheet, r, c, staged_before, after);
                    }
                    wrote_any = true;
                }
            }
            if wrote_any {
                if self.enable_changelog {
                    self.on_forward_logged_mutation();
                } else {
                    self.invalidate_history_for_unjournaled_mutation();
                }
            }
            Ok(())
        } else if self.enable_changelog {
            let sheet_id = self
                .engine
                .sheet_id(sheet)
                .unwrap_or_else(|| self.engine.add_sheet(sheet).expect("add sheet"));

            // Capture each cell's prior staged text before the batch edit clears it.
            let mut staged_before: Vec<(u32, u32, Option<String>)> = Vec::new();
            for (ri, rforms) in rows.iter().enumerate() {
                let r = start_row + ri as u32;
                for (ci, _f) in rforms.iter().enumerate() {
                    let c = start_col + ci as u32;
                    staged_before.push((r, c, self.staged_formula_cell(sheet, r, c)));
                }
            }

            // Clear logged redo and any prior action-journal stacks before the first
            // logged write so a partial failure cannot leave stale history behind (B4).
            if !staged_before.is_empty() {
                self.on_forward_logged_mutation();
            }

            self.engine
                .edit_with_logger(&mut self.log, |editor| -> Result<(), IoError> {
                    for (ri, rforms) in rows.iter().enumerate() {
                        let r = start_row + ri as u32;
                        for (ci, f) in rforms.iter().enumerate() {
                            let c = start_col + ci as u32;
                            let cell = formualizer_eval::reference::CellRef::new(
                                sheet_id,
                                formualizer_eval::reference::Coord::from_excel(r, c, true, true),
                            );
                            let with_eq = if f.starts_with('=') {
                                f.clone()
                            } else {
                                format!("={f}")
                            };
                            let ast = formualizer_parse::parser::parse(&with_eq)
                                .map_err(|e| IoError::from_backend("parser", e))?;
                            editor
                                .try_set_cell_formula(cell, ast)
                                .map_err(IoError::Engine)?;
                        }
                    }
                    Ok(())
                })
                .map_err(|e| IoError::from_backend("editor", e))??;
            self.sync_spill_action_history();

            for (ri, rforms) in rows.iter().enumerate() {
                let r = start_row + ri as u32;
                for (ci, _f) in rforms.iter().enumerate() {
                    let c = start_col + ci as u32;
                    self.engine.clear_staged_formula_text(sheet, r, c);
                }
            }
            // Setting a graph formula clears any staged text; record per-cell deltas.
            for (r, c, before) in staged_before {
                if before.is_some() {
                    self.record_staged_formula_cell_change(sheet, r, c, before, None);
                }
            }
            self.engine.mark_data_edited();
            Ok(())
        } else {
            // Invalidate before the first write so a mid-batch `?` error after a
            // committed prefix cannot leave stale undo/redo stacks intact (B4).
            if rows.iter().any(|r| !r.is_empty()) {
                self.invalidate_history_for_unjournaled_mutation();
            }
            for (ri, rforms) in rows.iter().enumerate() {
                let r = start_row + ri as u32;
                for (ci, f) in rforms.iter().enumerate() {
                    let c = start_col + ci as u32;
                    let with_eq = if f.starts_with('=') {
                        f.clone()
                    } else {
                        format!("={f}")
                    };
                    let ast = formualizer_parse::parser::parse(&with_eq)
                        .map_err(|e| IoError::from_backend("parser", e))?;
                    self.engine
                        .set_cell_formula(sheet, r, c, ast)
                        .map_err(IoError::Engine)?;
                    self.engine.clear_staged_formula_text(sheet, r, c);
                }
            }
            Ok(())
        }
    }

    // Evaluation
    pub fn prepare_graph_all(&mut self) -> Result<(), IoError> {
        self.engine.build_graph_all().map_err(|error| {
            if matches!(
                error.extra(),
                formualizer_common::ExcelErrorExtra::Resource { .. }
            ) {
                IoError::Engine(error)
            } else {
                IoError::from_backend("parser", error)
            }
        })
    }
    pub fn prepare_graph_for_sheets<'a, I: IntoIterator<Item = &'a str>>(
        &mut self,
        sheets: I,
    ) -> Result<(), IoError> {
        self.engine.build_graph_for_sheets(sheets).map_err(|error| {
            if matches!(
                error.extra(),
                formualizer_common::ExcelErrorExtra::Resource { .. }
            ) {
                IoError::Engine(error)
            } else {
                IoError::from_backend("parser", error)
            }
        })
    }

    /// Transactionally prepare the transitive ordinary-formula closure for typed targets.
    /// This does not evaluate the requested cells.
    pub fn prepare_graph_for_targets(
        &mut self,
        targets: &[formualizer_eval::engine::EvaluationTarget],
        options: formualizer_eval::engine::TargetEvalOptions<'_>,
    ) -> Result<formualizer_eval::engine::PreparedTargetGraphReport, IoError> {
        self.engine
            .prepare_graph_for_targets(targets, options)
            .map_err(IoError::Engine)
    }

    /// Cell-target convenience wrapper over `prepare_graph_for_targets`.
    pub fn prepare_graph_for_cells(
        &mut self,
        targets: &[(&str, u32, u32)],
    ) -> Result<formualizer_eval::engine::PreparedTargetGraphReport, IoError> {
        let targets = targets
            .iter()
            .map(
                |(sheet, row, col)| formualizer_eval::engine::EvaluationTarget::Cell {
                    sheet: (*sheet).to_string(),
                    row: *row,
                    col: *col,
                },
            )
            .collect::<Vec<_>>();
        self.prepare_graph_for_targets(&targets, Default::default())
    }

    /// Range-target convenience wrapper over `prepare_graph_for_targets`.
    pub fn prepare_graph_for_ranges(
        &mut self,
        targets: &[RangeAddress],
    ) -> Result<formualizer_eval::engine::PreparedTargetGraphReport, IoError> {
        let targets = targets
            .iter()
            .cloned()
            .map(formualizer_eval::engine::EvaluationTarget::Range)
            .collect::<Vec<_>>();
        self.prepare_graph_for_targets(&targets, Default::default())
    }

    pub fn evaluate_targets(
        &mut self,
        targets: &[formualizer_eval::engine::EvaluationTarget],
    ) -> Result<formualizer_eval::engine::EvalResult, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_targets(targets)
            .map_err(IoError::Engine)
    }

    pub fn evaluate_targets_with_options(
        &mut self,
        targets: &[formualizer_eval::engine::EvaluationTarget],
        options: formualizer_eval::engine::TargetEvalOptions<'_>,
    ) -> Result<formualizer_eval::engine::EvalResult, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_targets_with_options(targets, options)
            .map_err(IoError::Engine)
    }

    pub fn evaluate_targets_cancellable(
        &mut self,
        targets: &[formualizer_eval::engine::EvaluationTarget],
        cancel: formualizer_eval::engine::CancelToken,
    ) -> Result<formualizer_eval::engine::EvalResult, IoError> {
        self.preserving_partial_evaluation();
        // Cancellation now reaches target *preparation* as well as evaluation.
        // Previously this passed only the evaluation-side flag, leaving the
        // preparation checkpoints inert.
        let options = formualizer_eval::engine::TargetEvalOptions {
            cancel: Some(cancel),
            ..Default::default()
        };
        self.engine
            .evaluate_targets_with_options(targets, options)
            .map_err(IoError::Engine)
    }

    pub fn evaluate_targets_with_delta(
        &mut self,
        targets: &[formualizer_eval::engine::EvaluationTarget],
    ) -> Result<
        (
            formualizer_eval::engine::EvalResult,
            formualizer_eval::engine::TargetEvalDelta,
        ),
        IoError,
    > {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_targets_with_delta(targets)
            .map_err(IoError::Engine)
    }

    pub fn evaluate_cell(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
    ) -> Result<LiteralValue, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_cell(sheet, row, col)
            .map_err(IoError::Engine)
            .map(|value| value.unwrap_or(LiteralValue::Empty))
    }
    pub fn evaluate_cells(
        &mut self,
        targets: &[(&str, u32, u32)],
    ) -> Result<Vec<LiteralValue>, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_cells(targets)
            .map_err(IoError::Engine)
            .map(|values| {
                values
                    .into_iter()
                    .map(|v| v.unwrap_or(LiteralValue::Empty))
                    .collect()
            })
    }

    pub fn evaluate_cells_cancellable(
        &mut self,
        targets: &[(&str, u32, u32)],
        cancel: formualizer_eval::engine::CancelToken,
    ) -> Result<Vec<LiteralValue>, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_cells_cancellable(targets, cancel)
            .map_err(IoError::Engine)
            .map(|values| {
                values
                    .into_iter()
                    .map(|v| v.unwrap_or(LiteralValue::Empty))
                    .collect()
            })
    }
    pub fn evaluate_cells_with_delta(
        &mut self,
        targets: &[(&str, u32, u32)],
    ) -> Result<(Vec<LiteralValue>, formualizer_eval::engine::EvalDelta), IoError> {
        self.preserving_partial_evaluation();
        let (values, delta) = self
            .engine
            .evaluate_cells_with_delta(targets)
            .map_err(IoError::Engine)?;
        Ok((
            values
                .into_iter()
                .map(|value| value.unwrap_or(LiteralValue::Empty))
                .collect(),
            delta,
        ))
    }

    pub fn evaluate_cells_with_delta_policy(
        &mut self,
        targets: &[(&str, u32, u32)],
        policy: formualizer_eval::engine::EvalDeltaCompatibilityPolicy,
    ) -> Result<(Vec<LiteralValue>, formualizer_eval::engine::EvalDelta), IoError> {
        self.preserving_partial_evaluation();
        let (values, delta) = self
            .engine
            .evaluate_cells_with_delta_policy(targets, policy)
            .map_err(IoError::Engine)?;
        Ok((
            values
                .into_iter()
                .map(|value| value.unwrap_or(LiteralValue::Empty))
                .collect(),
            delta,
        ))
    }

    pub fn evaluate_cells_with_target_delta(
        &mut self,
        targets: &[(&str, u32, u32)],
    ) -> Result<(Vec<LiteralValue>, formualizer_eval::engine::TargetEvalDelta), IoError> {
        self.preserving_partial_evaluation();
        let (values, delta) = self
            .engine
            .evaluate_cells_with_target_delta(targets)
            .map_err(IoError::Engine)?;
        Ok((
            values
                .into_iter()
                .map(|value| value.unwrap_or(LiteralValue::Empty))
                .collect(),
            delta,
        ))
    }

    pub fn evaluate_all(&mut self) -> Result<formualizer_eval::engine::EvalResult, IoError> {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) {
            return sink
                .pass(
                    &mut self.engine,
                    None,
                    Box::new(|engine, cancel| {
                        engine
                            .evaluate_all_for_snapshot(cancel)
                            .map(|evaluated| (evaluated, ()))
                    }),
                )
                .map(|(evaluated, ())| evaluated);
        }
        self.engine.evaluate_all().map_err(IoError::Engine)
    }

    pub fn evaluate_all_with_delta(
        &mut self,
    ) -> Result<
        (
            formualizer_eval::engine::EvalResult,
            formualizer_eval::engine::EvalDelta,
        ),
        IoError,
    > {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) {
            return sink.pass(
                &mut self.engine,
                None,
                Box::new(|engine, _| {
                    engine.evaluate_all_for_snapshot_with_delta_policy(
                        formualizer_eval::engine::EvalDeltaCompatibilityPolicy::Unlimited,
                    )
                }),
            );
        }
        self.engine
            .evaluate_all_with_delta()
            .map_err(IoError::Engine)
    }

    pub fn evaluate_all_with_delta_policy(
        &mut self,
        policy: formualizer_eval::engine::EvalDeltaCompatibilityPolicy,
    ) -> Result<
        (
            formualizer_eval::engine::EvalResult,
            formualizer_eval::engine::EvalDelta,
        ),
        IoError,
    > {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) {
            return sink.pass(
                &mut self.engine,
                None,
                Box::new(move |engine, _| {
                    engine.evaluate_all_for_snapshot_with_delta_policy(policy)
                }),
            );
        }
        self.engine
            .evaluate_all_with_delta_policy(policy)
            .map_err(IoError::Engine)
    }

    pub fn evaluate_all_with_target_delta(
        &mut self,
    ) -> Result<
        (
            formualizer_eval::engine::EvalResult,
            formualizer_eval::engine::TargetEvalDelta,
        ),
        IoError,
    > {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) {
            return sink.pass(
                &mut self.engine,
                None,
                Box::new(|engine, _| engine.evaluate_all_for_snapshot_with_target_delta()),
            );
        }
        self.engine
            .evaluate_all_with_target_delta()
            .map_err(IoError::Engine)
    }

    /// Continue full recalculation until a cooperative stop boundary.
    pub fn evaluate_all_until(
        &mut self,
        stop: formualizer_eval::engine::EvaluationStop,
    ) -> Result<formualizer_eval::engine::EvaluationProgress, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_all_until(stop)
            .map_err(IoError::Engine)
    }

    /// Start an explicit recalculation job; evaluate_* calls are refused until it ends.
    pub fn begin_recalc(
        &mut self,
        options: formualizer_eval::engine::RecalcJobOptions,
    ) -> Result<(), formualizer_eval::engine::RecalcJobError> {
        #[cfg(feature = "xlsx-recalc")]
        if self.preserving_live() {
            return Err(formualizer_eval::engine::RecalcJobError::Evaluation(
                ExcelError::new(ExcelErrorKind::NImpl).with_message(
                    "stepwise recalculation is not available on a source-preserving workbook: call evaluate_all()",
                ),
            ));
        }
        self.engine.begin_recalc(options)
    }
    /// Step the explicit job. A returned evaluation error ends the job.
    pub fn step_recalc(
        &mut self,
        stop: formualizer_eval::engine::EvaluationStop,
    ) -> Result<formualizer_eval::engine::StepReport, formualizer_eval::engine::RecalcJobError>
    {
        self.engine.step_recalc(stop)
    }
    /// Replace the pending viewport priority; families remain indivisible.
    pub fn prioritize_recalc(
        &mut self,
        targets: &[formualizer_eval::engine::EvaluationTarget],
    ) -> Result<(), formualizer_eval::engine::RecalcJobError> {
        self.engine.prioritize_recalc(targets)
    }
    /// Drive a job with access to this Workbook between steps.
    ///
    /// Breaking pauses an active job. Finished and Cancelled are terminal.
    /// Step failures end the job and are returned without an IoError wrapper.
    pub fn recalc_with(
        &mut self,
        options: formualizer_eval::engine::RecalcJobOptions,
        stop_per_step: formualizer_eval::engine::EvaluationStop,
        mut on_step: impl FnMut(
            &mut Self,
            &formualizer_eval::engine::StepReport,
        ) -> std::ops::ControlFlow<()>,
    ) -> Result<formualizer_eval::engine::RecalcOutcome, formualizer_eval::engine::RecalcJobError>
    {
        #[cfg(feature = "xlsx-recalc")]
        if self.preserving_live() {
            return Err(formualizer_eval::engine::RecalcJobError::Evaluation(
                ExcelError::new(ExcelErrorKind::NImpl).with_message(
                    "stepwise recalculation is not available on a source-preserving workbook: call evaluate_all()",
                ),
            ));
        }
        use formualizer_eval::engine::{RecalcOutcome, StepPhase};
        self.begin_recalc(options)?;
        loop {
            let report = self.step_recalc(stop_per_step.clone())?;
            let flow = on_step(self, &report);
            if let Some(result) = report.result {
                return Ok(RecalcOutcome::Finished(result));
            }
            if report.phase == StepPhase::Cancelled || !self.has_active_recalc_job() {
                return Ok(RecalcOutcome::Cancelled);
            }
            if flow.is_break() {
                return Ok(RecalcOutcome::Paused);
            }
        }
    }

    /// End an explicit job, keeping installed work and pending dirtiness.
    pub fn cancel_recalc(&mut self) -> Option<formualizer_eval::engine::StepReport> {
        self.engine.cancel_recalc()
    }
    /// Whether this Workbook owns an active explicit job.
    pub fn has_active_recalc_job(&self) -> bool {
        self.engine.has_active_recalc_job()
    }
    /// Zero-based inclusive viewport coordinates.
    pub fn has_pending_in_rect(
        &self,
        sheet: formualizer_common::SheetId,
        r0: u32,
        c0: u32,
        r1: u32,
        c1: u32,
    ) -> bool {
        self.engine.has_pending_in_rect(sheet, r0, c0, r1, c1)
    }
    /// Zero-based inclusive viewport coordinates.
    pub fn pending_cells_in_rect(
        &self,
        sheet: formualizer_common::SheetId,
        r0: u32,
        c0: u32,
        r1: u32,
        c1: u32,
    ) -> formualizer_eval::engine::TargetEvalDelta {
        self.engine.pending_cells_in_rect(sheet, r0, c0, r1, c1)
    }

    /// Runs `run` (any full evaluation entry of this workbook) and reports
    /// progress to `callback`; see [`formualizer_eval::engine::Engine::with_progress`].
    /// Covers a source-preserving workbook too: the engine behind it is the same.
    pub fn with_progress<T>(
        &mut self,
        callback: Option<formualizer_eval::engine::ProgressCallback>,
        run: impl FnOnce(&mut Self) -> Result<T, IoError>,
    ) -> Result<T, IoError> {
        let Some(callback) = callback else {
            return run(self);
        };
        let reporter = formualizer_eval::engine::ProgressReporter::new(callback);
        self.engine.begin_progress(reporter.clone());
        let result = run(self);
        self.engine.end_progress();
        match result {
            Ok(value) => match reporter.finish_success() {
                Some(error) => Err(IoError::Engine(error)),
                None => Ok(value),
            },
            Err(error) => Err(error),
        }
    }

    pub fn evaluate_all_cancellable(
        &mut self,
        cancel: formualizer_eval::engine::CancelToken,
    ) -> Result<formualizer_eval::engine::EvalResult, IoError> {
        #[cfg(feature = "xlsx-recalc")]
        if let Some(sink) = self.preserving.as_deref_mut().filter(|sink| sink.is_live()) {
            return sink
                .pass(
                    &mut self.engine,
                    Some(cancel),
                    Box::new(|engine, cancel| {
                        engine
                            .evaluate_all_for_snapshot(cancel)
                            .map(|evaluated| (evaluated, ()))
                    }),
                )
                .map(|(evaluated, ())| evaluated);
        }
        self.engine
            .evaluate_all_cancellable(cancel)
            .map_err(IoError::Engine)
    }

    pub fn build_recalc_plan(&self) -> Result<formualizer_eval::engine::RecalcPlan, IoError> {
        self.engine.build_recalc_plan().map_err(IoError::Engine)
    }

    pub fn build_recalc_plan_for_targets(
        &mut self,
        targets: &[formualizer_eval::engine::EvaluationTarget],
    ) -> Result<formualizer_eval::engine::RecalcPlan, IoError> {
        self.engine
            .build_recalc_plan_for_targets(targets)
            .map_err(IoError::Engine)
    }

    pub fn build_recalc_plan_for_targets_with_options(
        &mut self,
        targets: &[formualizer_eval::engine::EvaluationTarget],
        options: formualizer_eval::engine::TargetEvalOptions<'_>,
    ) -> Result<formualizer_eval::engine::RecalcPlan, IoError> {
        self.engine
            .build_recalc_plan_for_targets_with_options(targets, options)
            .map_err(IoError::Engine)
    }

    pub fn evaluate_with_plan(
        &mut self,
        plan: &formualizer_eval::engine::RecalcPlan,
    ) -> Result<formualizer_eval::engine::EvalResult, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_recalc_plan(plan)
            .map_err(IoError::Engine)
    }

    pub fn evaluate_with_plan_controls(
        &mut self,
        plan: &formualizer_eval::engine::RecalcPlan,
        cancel: Option<formualizer_eval::engine::CancelToken>,
        deadline: Option<std::time::Instant>,
    ) -> Result<formualizer_eval::engine::EvalResult, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_recalc_plan_with_controls(plan, cancel, deadline)
            .map_err(IoError::Engine)
    }

    pub fn evaluate_with_plan_cancellable(
        &mut self,
        plan: &formualizer_eval::engine::RecalcPlan,
        cancel: formualizer_eval::engine::CancelToken,
    ) -> Result<formualizer_eval::engine::EvalResult, IoError> {
        self.preserving_partial_evaluation();
        self.engine
            .evaluate_recalc_plan_with_controls(plan, Some(cancel), None)
            .map_err(IoError::Engine)
    }

    pub fn get_eval_plan(&self, targets: &[(&str, u32, u32)]) -> Result<EvalPlan, IoError> {
        self.engine.get_eval_plan(targets).map_err(IoError::Engine)
    }

    pub fn get_eval_plan_with_options(
        &mut self,
        targets: &[(&str, u32, u32)],
        build_graph_if_needed: bool,
    ) -> Result<EvalPlan, IoError> {
        if build_graph_if_needed && self.engine.config.defer_graph_building {
            self.prepare_graph_all()?;
        }
        self.engine.get_eval_plan(targets).map_err(IoError::Engine)
    }

    // Named ranges
    pub fn define_named_range(
        &mut self,
        name: &str,
        address: &RangeAddress,
        scope: crate::traits::NamedRangeScope,
    ) -> Result<(), IoError> {
        let done = self.define_named_range_inner(name, address, scope);
        if done.is_ok() {
            self.invalidate_preserving(|| format!("defined name \"{name}\" was added"));
        }
        done
    }

    fn define_named_range_inner(
        &mut self,
        name: &str,
        address: &RangeAddress,
        scope: crate::traits::NamedRangeScope,
    ) -> Result<(), IoError> {
        let (definition, scope) = self.named_definition_with_scope(address, scope)?;
        if self.enable_changelog {
            self.engine
                .define_name_with_logger(&mut self.log, name, definition, scope)
                .map_err(|e| IoError::from_backend("editor", e))?;
            self.on_forward_logged_mutation();
            Ok(())
        } else {
            self.engine
                .define_name(name, definition, scope)
                .map_err(IoError::Engine)?;
            self.invalidate_history_for_unjournaled_mutation();
            Ok(())
        }
    }

    pub fn update_named_range(
        &mut self,
        name: &str,
        address: &RangeAddress,
        scope: crate::traits::NamedRangeScope,
    ) -> Result<(), IoError> {
        let done = self.update_named_range_inner(name, address, scope);
        if done.is_ok() {
            self.invalidate_preserving(|| format!("defined name \"{name}\" was changed"));
        }
        done
    }

    fn update_named_range_inner(
        &mut self,
        name: &str,
        address: &RangeAddress,
        scope: crate::traits::NamedRangeScope,
    ) -> Result<(), IoError> {
        let (definition, scope) = self.named_definition_with_scope(address, scope)?;
        if self.enable_changelog {
            self.engine
                .update_name_with_logger(&mut self.log, name, definition, scope)
                .map_err(|e| IoError::from_backend("editor", e))?;
            self.on_forward_logged_mutation();
            Ok(())
        } else {
            self.engine
                .update_name(name, definition, scope)
                .map_err(IoError::Engine)?;
            self.invalidate_history_for_unjournaled_mutation();
            Ok(())
        }
    }

    pub fn delete_named_range(
        &mut self,
        name: &str,
        scope: crate::traits::NamedRangeScope,
        sheet: Option<&str>,
    ) -> Result<(), IoError> {
        let done = self.delete_named_range_inner(name, scope, sheet);
        if done.is_ok() {
            self.invalidate_preserving(|| format!("defined name \"{name}\" was deleted"));
        }
        done
    }

    fn delete_named_range_inner(
        &mut self,
        name: &str,
        scope: crate::traits::NamedRangeScope,
        sheet: Option<&str>,
    ) -> Result<(), IoError> {
        let scope = self.name_scope_from_hint(scope, sheet)?;
        if self.enable_changelog {
            self.engine
                .delete_name_with_logger(&mut self.log, name, scope)
                .map_err(|e| IoError::from_backend("editor", e))?;
            self.on_forward_logged_mutation();
            Ok(())
        } else {
            self.engine
                .delete_name(name, scope)
                .map_err(IoError::Engine)?;
            self.invalidate_history_for_unjournaled_mutation();
            Ok(())
        }
    }

    pub fn has_name(&self, name: &str, scope_sheet: Option<&str>) -> bool {
        self.engine.has_name(name, scope_sheet)
    }

    pub fn resolved_name_value(
        &self,
        name: &str,
        scope_sheet: Option<&str>,
    ) -> Option<LiteralValue> {
        self.engine.resolved_name_value(name, scope_sheet)
    }

    /// Define a native table over an existing region.
    ///
    /// `range` is `(first_row, first_col, last_row, last_col)`, 1-based and
    /// inclusive, and covers the header row when `header_row` is true -- the same
    /// convention as the `tables` entry in the JSON workbook format.
    ///
    /// Tables are metadata over cells that already exist, so populate the region
    /// first with [`Workbook::set_value`] / [`Workbook::set_formula`]. Structured
    /// references such as `=SUM(Sales[Amount])` resolve immediately afterwards,
    /// and later edits inside the region propagate to formulas that read it.
    ///
    /// Tables do not auto-expand: writing below or beside a table does not grow
    /// it.
    pub fn define_table(
        &mut self,
        name: &str,
        sheet: &str,
        range: (u32, u32, u32, u32),
        headers: Vec<String>,
        header_row: bool,
        totals_row: bool,
    ) -> Result<(), ExcelError> {
        let done = self.define_table_inner(name, sheet, range, headers, header_row, totals_row);
        if done.is_ok() {
            self.invalidate_preserving(|| {
                format!("table \"{name}\" was defined on sheet \"{sheet}\"")
            });
        }
        done
    }

    fn define_table_inner(
        &mut self,
        name: &str,
        sheet: &str,
        range: (u32, u32, u32, u32),
        headers: Vec<String>,
        header_row: bool,
        totals_row: bool,
    ) -> Result<(), ExcelError> {
        let (first_row, first_col, last_row, last_col) = range;
        let invalid = |message: String| {
            Err(ExcelError::new(formualizer_common::ExcelErrorKind::Value).with_message(message))
        };
        if first_row == 0 || first_col == 0 || last_row == 0 || last_col == 0 {
            return invalid(
                "table range is 1-based; rows and columns must be greater than zero".to_string(),
            );
        }
        if first_row > last_row || first_col > last_col {
            return invalid(format!(
                "table range ({first_row},{first_col},{last_row},{last_col}) is inverted; \
                 expected (first_row, first_col, last_row, last_col)"
            ));
        }
        let Some(sheet_id) = self.engine.sheet_id(sheet) else {
            return Err(ExcelError::new(formualizer_common::ExcelErrorKind::Ref)
                .with_message(format!("Unknown sheet: {sheet}")));
        };
        let width = (last_col - first_col + 1) as usize;
        if headers.len() != width {
            return invalid(format!(
                "table `{name}` spans {width} column(s) but {} header(s) were supplied; \
                 headers name the table's columns and must match its width",
                headers.len()
            ));
        }
        if header_row && first_row == last_row {
            return invalid(format!(
                "table `{name}` declares a header row but its range is a single row, \
                 leaving no data rows"
            ));
        }

        // Rows and columns are >= 1 (checked above); the grid bound is the
        // other half of a valid range.
        let (Ok(start), Ok(end)) = (
            formualizer_eval::reference::Coord::try_new(first_row - 1, first_col - 1, true, true),
            formualizer_eval::reference::Coord::try_new(last_row - 1, last_col - 1, true, true),
        ) else {
            return invalid(format!(
                "table range ({first_row},{first_col},{last_row},{last_col}) is outside the \
                 sheet grid (1,048,576 rows by 16,384 columns)"
            ));
        };
        let start = formualizer_eval::reference::CellRef::new(sheet_id, start);
        let end = formualizer_eval::reference::CellRef::new(sheet_id, end);
        self.engine.define_table(
            name,
            formualizer_eval::reference::RangeRef::new(start, end),
            header_row,
            headers,
            totals_row,
        )?;
        self.invalidate_history_for_unjournaled_mutation();
        Ok(())
    }

    /// Resize a native table, retaining at least one body row. Undo/redo restores
    /// the previous extent together with any cell edits in the same action.
    pub fn resize_table(
        &mut self,
        name: &str,
        new_end_row: u32,
    ) -> Result<formualizer_eval::engine::TableMetadata, IoError> {
        self.action("resize_table", |action| {
            action.resize_table(name, new_end_row)
        })
    }

    /// Metadata for every defined table, ordered by name.
    pub fn tables(&self) -> Vec<formualizer_eval::engine::TableMetadata> {
        self.engine.tables()
    }

    pub fn table_metadata(&self, name: &str) -> Option<formualizer_eval::engine::TableMetadata> {
        self.engine.table_metadata(name)
    }

    /// Whether `a` and `b` spell the same defined name, folded as the
    /// engine folds names: case-insensitively unless `case_sensitive_names`.
    fn names_match(&self, a: &str, b: &str) -> bool {
        a == b || (!self.engine.config.case_sensitive_names && a.to_lowercase() == b.to_lowercase())
    }

    /// Resolve a named range (workbook-scoped or unique sheet-scoped) to an absolute address.
    /// The name is matched as formulas match it: case-insensitively, as in
    /// Excel, unless the engine is configured with `case_sensitive_names`.
    pub fn named_range_address(&self, name: &str) -> Option<RangeAddress> {
        if let Some((_, named)) = self
            .engine
            .named_ranges_iter()
            .find(|(n, _)| self.names_match(n, name))
        {
            return self.named_definition_to_address(&named.definition);
        }

        let mut resolved: Option<RangeAddress> = None;
        for ((_sheet_id, candidate), named) in self.engine.sheet_named_ranges_iter() {
            if self.names_match(candidate, name)
                && let Some(address) = self.named_definition_to_address(&named.definition)
            {
                if resolved.is_some() {
                    return None; // ambiguous sheet-scoped name
                }
                resolved = Some(address);
            }
        }
        resolved
    }

    fn named_definition_with_scope(
        &mut self,
        address: &RangeAddress,
        scope: crate::traits::NamedRangeScope,
    ) -> Result<(NamedDefinition, NameScope), IoError> {
        let sheet_id = self.ensure_sheet_for_address(address)?;
        let scope = match scope {
            crate::traits::NamedRangeScope::Workbook => NameScope::Workbook,
            crate::traits::NamedRangeScope::Sheet => NameScope::Sheet(sheet_id),
        };
        let sr0 = address.start_row.saturating_sub(1);
        let sc0 = address.start_col.saturating_sub(1);
        let er0 = address.end_row.saturating_sub(1);
        let ec0 = address.end_col.saturating_sub(1);
        let start_ref = formualizer_eval::reference::CellRef::new(
            sheet_id,
            formualizer_eval::reference::Coord::new(sr0, sc0, true, true),
        );
        if sr0 == er0 && sc0 == ec0 {
            Ok((NamedDefinition::Cell(start_ref), scope))
        } else {
            let end_ref = formualizer_eval::reference::CellRef::new(
                sheet_id,
                formualizer_eval::reference::Coord::new(er0, ec0, true, true),
            );
            let range_ref = formualizer_eval::reference::RangeRef::new(start_ref, end_ref);
            Ok((NamedDefinition::Range(range_ref), scope))
        }
    }

    fn name_scope_from_hint(
        &mut self,
        scope: crate::traits::NamedRangeScope,
        sheet: Option<&str>,
    ) -> Result<NameScope, IoError> {
        match scope {
            crate::traits::NamedRangeScope::Workbook => Ok(NameScope::Workbook),
            crate::traits::NamedRangeScope::Sheet => {
                let sheet = sheet.ok_or_else(|| IoError::Backend {
                    backend: "workbook".to_string(),
                    message: "Sheet scope requires a sheet name".to_string(),
                })?;
                let sheet_id = self
                    .engine
                    .sheet_id(sheet)
                    .ok_or_else(|| IoError::Backend {
                        backend: "workbook".to_string(),
                        message: "Sheet not found".to_string(),
                    })?;
                Ok(NameScope::Sheet(sheet_id))
            }
        }
    }

    fn ensure_sheet_for_address(
        &mut self,
        address: &RangeAddress,
    ) -> Result<formualizer_eval::SheetId, IoError> {
        let sheet_id = self
            .engine
            .sheet_id(&address.sheet)
            .or_else(|| self.engine.add_sheet(&address.sheet).ok())
            .ok_or_else(|| IoError::Backend {
                backend: "workbook".to_string(),
                message: "Sheet not found".to_string(),
            })?;
        self.ensure_arrow_sheet_capacity(
            &address.sheet,
            address.end_row as usize,
            address.end_col as usize,
        );
        Ok(sheet_id)
    }

    fn named_definition_to_address(&self, definition: &NamedDefinition) -> Option<RangeAddress> {
        match definition {
            NamedDefinition::Cell(cell) => {
                let sheet = self.engine.sheet_name(cell.sheet_id).to_string();
                let row = cell.coord.row() + 1;
                let col = cell.coord.col() + 1;
                RangeAddress::new(sheet, row, col, row, col).ok()
            }
            NamedDefinition::Range(range) => {
                if range.start.sheet_id != range.end.sheet_id {
                    return None;
                }
                let sheet = self.engine.sheet_name(range.start.sheet_id).to_string();
                let start_row = range.start.coord.row() + 1;
                let start_col = range.start.coord.col() + 1;
                let end_row = range.end.coord.row() + 1;
                let end_col = range.end.coord.col() + 1;
                RangeAddress::new(sheet, start_row, start_col, end_row, end_col).ok()
            }
            NamedDefinition::Literal(_) => None,
            NamedDefinition::Formula { .. } => {
                #[cfg(feature = "tracing")]
                tracing::debug!("formula-backed named ranges are not yet supported");
                None
            }
        }
    }

    // Persistence/transactions via SpreadsheetWriter (self implements writer)
    pub fn begin_tx<'a, W: SpreadsheetWriter>(
        &'a mut self,
        writer: &'a mut W,
    ) -> crate::transaction::WriteTransaction<'a, W> {
        crate::transaction::WriteTransaction::new(writer)
    }

    // Loading via streaming ingest (Arrow base + graph formulas)
    /// Load a workbook from a backend reader.
    ///
    /// # Cycle-config precedence (spec §9, RFC #113)
    ///
    /// When the file carries `<calcPr iterate="1">` (XLSX backends), the
    /// FILE'S iterative-calculation settings override the cycle config in
    /// `config` — including an explicit caller `Static`/`Error` choice. The
    /// calcPr element is the document's persisted calculation setting and
    /// governs how the document computes, matching how Excel opens files.
    /// A file with `iterate` absent/`0` (or a backend with no calc settings
    /// at all, e.g. JSON/CSV) leaves the caller's cycle config untouched.
    /// Callers that must force a policy can adjust the engine config after
    /// load.
    ///
    /// # Self-references in loaded content
    ///
    /// Bulk load never rejects formulas for cycle reasons: a direct
    /// self-reference (`A1 = =A1+1`) loads under ANY cycle config and is
    /// resolved at evaluation time (`#CIRC!` under the default policy,
    /// iterated under `Runtime`+`Iterate`). The eager self-reference
    /// rejection is an interactive-edit nicety on `set_formula`, never a
    /// load-path gate (see `tests/cycle_persistence.rs`).
    pub fn from_reader<B>(
        backend: B,
        strategy: LoadStrategy,
        config: WorkbookConfig,
    ) -> Result<Self, IoError>
    where
        B: SpreadsheetReader + formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>,
        IoError: From<<B as formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>>::Error>,
    {
        let (wb, _) = Self::from_reader_with_adapter_stats(backend, strategy, config)?;
        Ok(wb)
    }

    pub fn from_reader_with_adapter_stats<B>(
        backend: B,
        strategy: LoadStrategy,
        config: WorkbookConfig,
    ) -> Result<(Self, Option<AdapterLoadStats>), IoError>
    where
        B: SpreadsheetReader + formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>,
        IoError: From<<B as formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>>::Error>,
    {
        // The reader (umya, calamine) streams the file into the engine here;
        // a panic in it is a load error instead of an unwind into the caller
        // (see `panic_guard`; not on wasm, which aborts on panic).
        crate::panic_guard::catch_load_panic(
            || Self::from_reader_with_adapter_stats_unguarded(backend, strategy, config),
            |message| IoError::Backend {
                backend: "reader".to_string(),
                message,
            },
        )
    }

    fn from_reader_with_adapter_stats_unguarded<B>(
        mut backend: B,
        _strategy: LoadStrategy,
        mut config: WorkbookConfig,
    ) -> Result<(Self, Option<AdapterLoadStats>), IoError>
    where
        B: SpreadsheetReader + formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>,
        IoError: From<<B as formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>>::Error>,
    {
        // Apply XLSX `<calcPr>` iterative-calculation settings to the cycle
        // config *before* the engine is built (spec §9). The engine validates
        // its `CycleConfig` at construction, so this must happen here, not after
        // `new_with_config`. When `iterate` is enabled the mapper also flips
        // `detection` to `Runtime` (see `calc_pr` module docs) so the resulting
        // config is valid and `from_reader` never panics.
        let parsed_calc = backend.calc_settings();
        if let Some(settings) = parsed_calc.as_ref() {
            config.eval.cycle =
                crate::calc_pr::apply_calc_settings_to_cycle(settings, config.eval.cycle);
        }

        #[cfg(feature = "xlsx-recalc")]
        let external_links = backend.cached_external_link_values();
        #[cfg(feature = "xlsx-recalc")]
        if external_links
            .as_ref()
            .is_some_and(|s| !s.refused_formulas.is_empty())
        {
            // Unsupported external formulas need per-cell calculation errors.
            // Use eager ingestion so compressed/deferred replay cannot reinstall them.
            config.eval.defer_graph_building = false;
            config.eval.formula_plane_mode = formualizer_eval::engine::FormulaPlaneMode::Off;
        }
        let mut wb = Self::new_with_config(config);
        #[cfg(feature = "xlsx-recalc")]
        if let Some(snapshot) = external_links.as_ref() {
            let resolver = WBResolver {
                external: Some(snapshot.values.clone()),
                ..WBResolver::new(
                    wb.custom_functions.clone(),
                    wb.custom_function_revision.clone(),
                )
            };
            let limits = wb.engine.workbook_load_limits().clone();
            wb.engine = formualizer_eval::engine::Engine::new(resolver, wb.engine.config.clone());
            wb.engine.set_workbook_load_limits(limits);
            for name in snapshot.values.scalar_names() {
                wb.engine.define_source_scalar(name, Some(0))?;
            }
            for name in snapshot.values.range_names() {
                wb.engine.define_source_table(name, Some(0))?;
            }
            wb.cached_external_link_indices = snapshot.indices.clone();
            wb.refused_external_formulas = snapshot.refused_formulas.clone();
        }
        // Retain round-trip-only calcPr attributes (calcMode/fullCalcOnLoad) so
        // the XLSX write path can re-emit them; iterate* are sourced from the
        // live engine config at save time.
        wb.calc_settings = parsed_calc;
        backend
            .stream_into_engine(&mut wb.engine)
            .map_err(IoError::from)?;
        wb.name_import_diagnostics = backend.name_import_diagnostics();
        wb.sheet_import_diagnostics = backend.sheet_import_diagnostics();
        #[cfg(feature = "xlsx-recalc")]
        for (sheet, row, col) in wb.refused_external_formulas.keys() {
            wb.engine.clear_staged_formula_text(sheet, *row, *col);
            wb.engine.set_cell_formula(
                sheet,
                *row,
                *col,
                formualizer_parse::parser::parse("=#REF!").expect("error literal"),
            )?;
        }
        let stats = backend.load_stats();
        Ok((wb, stats))
    }

    pub fn from_reader_with_config<B>(
        backend: B,
        strategy: LoadStrategy,
        config: WorkbookConfig,
    ) -> Result<Self, IoError>
    where
        B: SpreadsheetReader + formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>,
        IoError: From<<B as formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>>::Error>,
    {
        Self::from_reader(backend, strategy, config)
    }

    pub fn from_reader_with_mode<B>(
        backend: B,
        strategy: LoadStrategy,
        mode: WorkbookMode,
    ) -> Result<Self, IoError>
    where
        B: SpreadsheetReader + formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>,
        IoError: From<<B as formualizer_eval::engine::ingest::EngineLoadStream<WBResolver>>::Error>,
    {
        let config = match mode {
            WorkbookMode::Ephemeral => WorkbookConfig::ephemeral(),
            WorkbookMode::Interactive => WorkbookConfig::interactive(),
        };
        Self::from_reader(backend, strategy, config)
    }
}

// Implement SpreadsheetWriter so external transactions can target Workbook
impl SpreadsheetWriter for Workbook {
    type Error = IoError;

    fn write_cell(
        &mut self,
        sheet: &str,
        row: u32,
        col: u32,
        data: crate::traits::CellData,
    ) -> Result<(), Self::Error> {
        if let Some(v) = data.value {
            self.set_value(sheet, row, col, v)?;
        }
        if let Some(f) = data.formula {
            self.set_formula(sheet, row, col, &f)?;
        }
        Ok(())
    }
    fn write_range(
        &mut self,
        sheet: &str,
        cells: BTreeMap<(u32, u32), crate::traits::CellData>,
    ) -> Result<(), Self::Error> {
        for ((r, c), d) in cells {
            self.write_cell(sheet, r, c, d)?;
        }
        Ok(())
    }
    fn clear_range(
        &mut self,
        sheet: &str,
        start: (u32, u32),
        end: (u32, u32),
    ) -> Result<(), Self::Error> {
        for r in start.0..=end.0 {
            for c in start.1..=end.1 {
                self.set_value(sheet, r, c, LiteralValue::Empty)?;
            }
        }
        Ok(())
    }
    fn create_sheet(&mut self, name: &str) -> Result<(), Self::Error> {
        self.add_sheet(name).map_err(IoError::Engine)
    }
    fn delete_sheet(&mut self, name: &str) -> Result<(), Self::Error> {
        self.delete_sheet(name).map_err(IoError::Engine)
    }
    fn rename_sheet(&mut self, old: &str, new: &str) -> Result<(), Self::Error> {
        self.rename_sheet(old, new).map_err(IoError::Engine)
    }
    fn flush(&mut self) -> Result<(), Self::Error> {
        Ok(())
    }
}

//! Proc macros for the Rustvello distributed task library.
//!
//! Provides `#[rustvello::task]` and `#[rustvello::workflow]` attribute macros
//! that generate a [`Task`] trait implementation from a plain function.

use proc_macro::TokenStream;
use quote::{format_ident, quote};
use rustvello_proto::config::TaskConfig;
use rustvello_proto::rate::{RateLimit, RateLimitBy, RateLimitError, MAX_RATE_BURST};
use rustvello_proto::status::ConcurrencyControlType;
use syn::ext::IdentExt;
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::{
    parse_macro_input, FnArg, GenericArgument, Ident, ItemFn, LitBool, LitInt, LitStr, Pat,
    PathArguments, ReturnType, Token, Type,
};

/// Define a Rustvello task from a function.
///
/// Generates a params struct (if the function has parameters), a task struct,
/// and a [`Task`](rustvello_core::task::Task) trait implementation.
///
/// # Basic usage
///
/// ```rust,ignore
/// #[rustvello::task]
/// fn add(x: i32, y: i32) -> i32 {
///     x + y
/// }
/// ```
///
/// This generates:
/// - `AddParams` — a serializable struct with fields `x: i32, y: i32`
/// - `AddTask` — a unit struct implementing `Task`
/// - The original `add` function is preserved for direct calls
///
/// # Configuration
///
/// ```rust,ignore
/// #[rustvello::task(max_retries = 3)]
/// fn process(data: String) -> String {
///     data.to_uppercase()
/// }
/// ```
///
/// # Fallible tasks
///
/// If the function returns `Result<T, _>` or `RustvelloResult<T>`, the
/// macro extracts `T` as the task's result type and passes the function's
/// return value through without wrapping in `Ok`.
///
/// ```rust,ignore
/// #[rustvello::task]
/// fn divide(x: f64, y: f64) -> RustvelloResult<f64> {
///     if y == 0.0 {
///         return Err(RustvelloError::runner_err("division by zero".into()));
///     }
///     Ok(x / y)
/// }
/// ```
///
/// # Async tasks
///
/// An `async fn` becomes a task whose body the runner awaits natively on its
/// Tokio runtime: it holds no blocking thread while it waits on I/O, and the
/// worker count still bounds how many run at once. The invocation context,
/// W3C trace context and tracing span follow the future across `.await`
/// points, and retries, results and errors behave as for synchronous tasks.
/// The future must be `Send`.
///
/// ```rust,ignore
/// #[rustvello::task(max_retries = 2)]
/// async fn fetch_length(url: String) -> RustvelloResult<usize> {
///     let body = http_get(&url).await?;
///     Ok(body.len())
/// }
/// ```
///
/// `blocking = true` is rejected on an `async fn`; move blocking sections into
/// `tokio::task::spawn_blocking` inside the body instead.
///
/// # Supported attributes
///
/// | Attribute       | Type       | Description                                     |
/// |-----------------|------------|-------------------------------------------------|
/// | `max_retries`   | `u32`      | Maximum retry attempts (default: 0)             |
/// | `module`        | `&str`     | Override module in TaskId                        |
/// | `concurrency`   | `&str`     | Concurrency control: "unlimited"|"task"|"argument"|"none" |
/// | `registration_concurrency` | `&str` | Registration-time concurrency control    |
/// | `key_arguments` | `[&str]`   | Parameter names used as concurrency keys        |
/// | `cache_results` | `bool`     | Cache results for identical arguments            |
/// | `disable_cache_args` | `[&str]` | Arg names to exclude from cache key          |
/// | `retry_for_errors` | `[&str]` | Error type names that trigger retries            |
/// | `on_diff_non_key_args_raise` | `bool` | Raise on non-key arg mismatch          |
/// | `parallel_batch_size` | `usize` | Batch size for parallelize()                   |
/// | `blocking`      | `bool`     | Run on a blocking thread                         |
/// | `queue`         | `&str`     | Logical broker queue                             |
/// | `priority`      | `f64`      | Broker priority from -100.0 through 100.0       |
/// | `retry_delay_ms` | `u64`     | First retry delay; 0 (default) retries at once   |
/// | `retry_max_delay_ms` | `u64` | Cap of the exponential delay (default 300000)    |
/// | `retry_backoff` | `f64`      | Delay growth factor per retry (default 2.0)      |
/// | `retry_jitter`  | `&str`     | "equal" (default), "full" or "none"              |
/// | `timeout_ms`    | `u64`      | Execution deadline of one attempt                |
/// | `retry_on_timeout` | `bool`  | Whether timed-out attempts may retry (default true) |
/// | `timeout_grace_ms` | `u64`   | Time a body may run after its deadline before it is abandoned (default 10000) |
/// | `max_recoveries` | `u32`     | Recoveries after a dead worker; 0 runs at most once |
/// | `on_concurrency_limit` | `&str` | "skip" (default) or "wait": what a run refused by the concurrency limit does |
/// | `rate_limit`    | `&str`     | Most starts per period over all workers: "10/s", "10/m", "10/h" or "10/d" |
/// | `rate_limit_by` | `&str`     | "task" (default), or "keys": one limit per value of `key_arguments` |
/// | `rate_limit_burst` | `u32`   | Starts allowed at once after a quiet time, 1 to 1000 (default: one second's worth, at least 1) |
#[proc_macro_attribute]
pub fn task(attr: TokenStream, item: TokenStream) -> TokenStream {
    let attrs = parse_macro_input!(attr as TaskAttrs);
    let func = parse_macro_input!(item as ItemFn);

    match expand_task(attrs, func) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

/// Define an explicit workflow root or sub-workflow root.
///
/// This accepts the same configuration attributes as [`task`] and marks the
/// generated task as workflow-defining. Ordinary `#[task]` functions remain
/// standalone unless invoked from inside a workflow.
#[proc_macro_attribute]
pub fn workflow(attr: TokenStream, item: TokenStream) -> TokenStream {
    let mut attrs = parse_macro_input!(attr as TaskAttrs);
    attrs.is_workflow_task = true;
    let func = parse_macro_input!(item as ItemFn);

    match expand_task(attrs, func) {
        Ok(tokens) => tokens.into(),
        Err(err) => err.to_compile_error().into(),
    }
}

// ---------------------------------------------------------------------------
// Attribute parsing
// ---------------------------------------------------------------------------

struct TaskAttrs {
    is_workflow_task: bool,
    max_retries: Option<u32>,
    module: Option<String>,
    concurrency: Option<String>,
    registration_concurrency: Option<String>,
    key_arguments: Option<Vec<String>>,
    cache_results: Option<bool>,
    disable_cache_args: Option<Vec<String>>,
    retry_for_errors: Option<Vec<String>>,
    on_diff_non_key_args_raise: Option<bool>,
    parallel_batch_size: Option<usize>,
    blocking: Option<bool>,
    queue: Option<String>,
    priority: Option<f64>,
    retry: RetryAttrs,
    on_concurrency_limit: Option<String>,
    rate: RateAttrs,
}

/// Rate limit attributes (all optional), checked where they are written.
#[derive(Default)]
struct RateAttrs {
    limit: Option<RateLimit>,
    by: Option<RateLimitBy>,
    burst: Option<u32>,
}

/// Retry backoff and deadline attributes (all optional).
#[derive(Default)]
struct RetryAttrs {
    retry_delay_ms: Option<u64>,
    retry_max_delay_ms: Option<u64>,
    retry_backoff: Option<f64>,
    retry_jitter: Option<String>,
    timeout_ms: Option<u64>,
    retry_on_timeout: Option<bool>,
    timeout_grace_ms: Option<u64>,
    max_recoveries: Option<u32>,
}

impl Parse for TaskAttrs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut max_retries = None;
        let mut module = None;
        let mut concurrency = None;
        let mut registration_concurrency = None;
        let mut key_arguments = None;
        let mut cache_results = None;
        let mut disable_cache_args = None;
        let mut retry_for_errors = None;
        let mut on_diff_non_key_args_raise = None;
        let mut parallel_batch_size = None;
        let mut blocking = None;
        let mut queue = None;
        let mut priority = None;
        let mut retry = RetryAttrs::default();
        let mut on_concurrency_limit = None;
        let mut rate = RateAttrs::default();

        while !input.is_empty() {
            let key: Ident = input.parse()?;
            input.parse::<Token![=]>()?;
            let key_str = key.to_string();

            // Helper to reject duplicate attribute keys
            macro_rules! check_dup {
                ($opt:expr) => {
                    if $opt.is_some() {
                        return Err(syn::Error::new(
                            key.span(),
                            format!("duplicate task attribute: `{}`", key_str),
                        ));
                    }
                };
            }

            match key_str.as_str() {
                "max_retries" => {
                    check_dup!(max_retries);
                    let lit: LitInt = input.parse()?;
                    max_retries = Some(lit.base10_parse()?);
                }
                "module" => {
                    check_dup!(module);
                    let lit: LitStr = input.parse()?;
                    module = Some(lit.value());
                }
                "concurrency" => {
                    check_dup!(concurrency);
                    let lit: LitStr = input.parse()?;
                    validate_concurrency_str(&lit)?;
                    concurrency = Some(lit.value());
                }
                "registration_concurrency" => {
                    check_dup!(registration_concurrency);
                    let lit: LitStr = input.parse()?;
                    validate_concurrency_str(&lit)?;
                    registration_concurrency = Some(lit.value());
                }
                "key_arguments" => {
                    check_dup!(key_arguments);
                    let content;
                    syn::bracketed!(content in input);
                    let items: Punctuated<LitStr, Token![,]> =
                        Punctuated::parse_terminated(&content)?;
                    key_arguments = Some(items.iter().map(LitStr::value).collect());
                }
                "cache_results" => {
                    check_dup!(cache_results);
                    let lit: LitBool = input.parse()?;
                    cache_results = Some(lit.value());
                }
                "blocking" => {
                    check_dup!(blocking);
                    let lit: LitBool = input.parse()?;
                    blocking = Some(lit.value());
                }
                "queue" => {
                    check_dup!(queue);
                    let lit: LitStr = input.parse()?;
                    queue = Some(lit.value());
                }
                "priority" => {
                    check_dup!(priority);
                    let negative = input.parse::<Option<Token![-]>>()?.is_some();
                    let lit: syn::Lit = input.parse()?;
                    let magnitude = match lit {
                        syn::Lit::Float(lit) => lit.base10_parse::<f64>()?,
                        syn::Lit::Int(lit) => lit.base10_parse::<f64>()?,
                        other => {
                            return Err(syn::Error::new_spanned(
                                other,
                                "priority must be a numeric literal",
                            ));
                        }
                    };
                    let value = if negative { -magnitude } else { magnitude };
                    if !(-100.0..=100.0).contains(&value) {
                        return Err(syn::Error::new(
                            key.span(),
                            "priority must be between -100.0 and 100.0",
                        ));
                    }
                    priority = Some(value);
                }
                "disable_cache_args" => {
                    check_dup!(disable_cache_args);
                    let content;
                    syn::bracketed!(content in input);
                    let items: Punctuated<LitStr, Token![,]> =
                        Punctuated::parse_terminated(&content)?;
                    disable_cache_args = Some(items.iter().map(LitStr::value).collect());
                }
                "retry_for_errors" => {
                    check_dup!(retry_for_errors);
                    let content;
                    syn::bracketed!(content in input);
                    let items: Punctuated<LitStr, Token![,]> =
                        Punctuated::parse_terminated(&content)?;
                    retry_for_errors = Some(items.iter().map(LitStr::value).collect());
                }
                "on_diff_non_key_args_raise" => {
                    check_dup!(on_diff_non_key_args_raise);
                    let lit: LitBool = input.parse()?;
                    on_diff_non_key_args_raise = Some(lit.value());
                }
                "parallel_batch_size" => {
                    check_dup!(parallel_batch_size);
                    let lit: LitInt = input.parse()?;
                    parallel_batch_size = Some(lit.base10_parse()?);
                }
                "retry_delay_ms" => {
                    check_dup!(retry.retry_delay_ms);
                    let lit: LitInt = input.parse()?;
                    retry.retry_delay_ms = Some(lit.base10_parse()?);
                }
                "retry_max_delay_ms" => {
                    check_dup!(retry.retry_max_delay_ms);
                    let lit: LitInt = input.parse()?;
                    retry.retry_max_delay_ms = Some(lit.base10_parse()?);
                }
                "timeout_ms" => {
                    check_dup!(retry.timeout_ms);
                    let lit: LitInt = input.parse()?;
                    let value: u64 = lit.base10_parse()?;
                    if value == 0 {
                        return Err(syn::Error::new(
                            lit.span(),
                            "timeout_ms must be greater than 0 (omit it for no deadline)",
                        ));
                    }
                    retry.timeout_ms = Some(value);
                }
                "retry_backoff" => {
                    check_dup!(retry.retry_backoff);
                    let lit: syn::Lit = input.parse()?;
                    let value = match lit {
                        syn::Lit::Float(lit) => lit.base10_parse::<f64>()?,
                        syn::Lit::Int(lit) => lit.base10_parse::<f64>()?,
                        other => {
                            return Err(syn::Error::new_spanned(
                                other,
                                "retry_backoff must be a numeric literal",
                            ));
                        }
                    };
                    if !value.is_finite() || value < 1.0 {
                        return Err(syn::Error::new(key.span(), "retry_backoff must be >= 1.0"));
                    }
                    retry.retry_backoff = Some(value);
                }
                "retry_jitter" => {
                    check_dup!(retry.retry_jitter);
                    let lit: LitStr = input.parse()?;
                    let value = lit.value();
                    if !matches!(value.as_str(), "none" | "full" | "equal") {
                        return Err(syn::Error::new(
                            lit.span(),
                            "retry_jitter must be \"none\", \"full\" or \"equal\"",
                        ));
                    }
                    retry.retry_jitter = Some(value);
                }
                "retry_on_timeout" => {
                    check_dup!(retry.retry_on_timeout);
                    let lit: LitBool = input.parse()?;
                    retry.retry_on_timeout = Some(lit.value());
                }
                "timeout_grace_ms" => {
                    check_dup!(retry.timeout_grace_ms);
                    let lit: LitInt = input.parse()?;
                    retry.timeout_grace_ms = Some(lit.base10_parse()?);
                }
                "max_recoveries" => {
                    check_dup!(retry.max_recoveries);
                    let lit: LitInt = input.parse()?;
                    retry.max_recoveries = Some(lit.base10_parse()?);
                }
                "on_concurrency_limit" => {
                    check_dup!(on_concurrency_limit);
                    let lit: LitStr = input.parse()?;
                    let value = lit.value();
                    if !matches!(value.as_str(), "skip" | "wait") {
                        return Err(syn::Error::new(
                            lit.span(),
                            "on_concurrency_limit must be \"skip\" or \"wait\"",
                        ));
                    }
                    on_concurrency_limit = Some(value);
                }
                "rate_limit" => {
                    check_dup!(rate.limit);
                    rate.limit = Some(parse_str(input)?);
                }
                "rate_limit_by" => {
                    check_dup!(rate.by);
                    rate.by = Some(parse_str(input)?);
                }
                "rate_limit_burst" => {
                    check_dup!(rate.burst);
                    let lit: LitInt = input.parse()?;
                    let burst: u32 = lit.base10_parse()?;
                    if !(1..=MAX_RATE_BURST).contains(&burst) {
                        return Err(syn::Error::new(lit.span(), RateLimitError::Burst(burst)));
                    }
                    rate.burst = Some(burst);
                }
                other => {
                    let known = [
                        "max_retries",
                        "module",
                        "concurrency",
                        "registration_concurrency",
                        "key_arguments",
                        "cache_results",
                        "disable_cache_args",
                        "retry_for_errors",
                        "on_diff_non_key_args_raise",
                        "parallel_batch_size",
                        "blocking",
                        "queue",
                        "priority",
                        "retry_delay_ms",
                        "retry_max_delay_ms",
                        "retry_backoff",
                        "retry_jitter",
                        "timeout_ms",
                        "retry_on_timeout",
                        "timeout_grace_ms",
                        "max_recoveries",
                        "on_concurrency_limit",
                        "rate_limit",
                        "rate_limit_by",
                        "rate_limit_burst",
                    ];
                    let suggestion = known
                        .iter()
                        .filter(|k| {
                            // Simple edit-distance heuristic: starts with same letter
                            // or shares a long common prefix
                            k.starts_with(&other[..1.min(other.len())])
                                || other.contains(&k[..3.min(k.len())])
                                || k.contains(&other[..3.min(other.len())])
                        })
                        .copied()
                        .next();
                    let msg = match suggestion {
                        Some(s) => format!(
                            "unknown task attribute: `{other}`. Did you mean `{s}`?\n\
                             Valid attributes: {}",
                            known.join(", ")
                        ),
                        None => format!(
                            "unknown task attribute: `{other}`.\n\
                             Valid attributes: {}",
                            known.join(", ")
                        ),
                    };
                    return Err(syn::Error::new(key.span(), msg));
                }
            }

            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }

        Ok(Self {
            is_workflow_task: false,
            max_retries,
            module,
            concurrency,
            registration_concurrency,
            key_arguments,
            cache_results,
            disable_cache_args,
            retry_for_errors,
            on_diff_non_key_args_raise,
            parallel_batch_size,
            blocking,
            queue,
            priority,
            retry,
            on_concurrency_limit,
            rate,
        })
    }
}

/// A string literal with a value of type `T`; its error points at the literal.
fn parse_str<T>(input: ParseStream) -> syn::Result<T>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    let lit: LitStr = input.parse()?;
    lit.value()
        .parse()
        .map_err(|error| syn::Error::new(lit.span(), error))
}

fn validate_concurrency_str(lit: &LitStr) -> syn::Result<()> {
    match lit.value().as_str() {
        "unlimited" | "task" | "argument" | "none" => Ok(()),
        other => Err(syn::Error::new(
            lit.span(),
            format!(
                "invalid concurrency value: `{other}`. \
                 Expected one of: \"unlimited\", \"task\", \"argument\", \"none\""
            ),
        )),
    }
}

// ---------------------------------------------------------------------------
// Expansion
// ---------------------------------------------------------------------------

fn expand_task(attrs: TaskAttrs, func: ItemFn) -> syn::Result<proc_macro2::TokenStream> {
    validate_function(&func)?;
    validate_attrs_against_params(&attrs, &func)?;
    let is_async = func.sig.asyncness.is_some();
    if is_async && attrs.blocking == Some(true) {
        return Err(syn::Error::new_spanned(
            &func.sig,
            "async tasks run natively on the runner's async runtime; `blocking = true` is not \
             supported on an `async fn` (use `tokio::task::spawn_blocking` inside the body)",
        ));
    }

    let fn_name = &func.sig.ident;
    let fn_name_str = fn_name.to_string();
    let vis = &func.vis;

    // PascalCase struct names
    let task_struct = format_ident!("{}Task", to_pascal_case(&fn_name_str));
    let params_struct = format_ident!("{}Params", to_pascal_case(&fn_name_str));
    let fn_name_register = format_ident!("__rustvello_register_{}", fn_name_str);

    // Crate paths — generated code references via rustvello's __private module
    let core_path = quote! { ::rustvello::__private::rustvello_core };
    let proto_path = quote! { ::rustvello::__private::rustvello_proto };
    let serde_path = quote! { ::rustvello::__private::serde };
    let serde_crate_str = "::rustvello::__private::serde";

    // Return type analysis
    let (result_type, wrap_ok) = parse_return_type(&func.sig.output)?;

    // Extract parameters
    let params = extract_params(&func)?;
    let param_names: Vec<&Ident> = params.iter().map(|(name, _)| name).collect();

    // Config builder
    let config_body = build_config(&attrs, &proto_path, is_async);

    // Module for TaskId
    let module_expr = match &attrs.module {
        Some(m) => quote! { #m },
        None => quote! { module_path!() },
    };
    // Delegating call to the original function
    let fn_call = if params.is_empty() {
        quote! { #fn_name() }
    } else {
        quote! { #fn_name(#(#param_names),*) }
    };
    let fn_call = if is_async {
        quote! { #fn_call.await }
    } else {
        fn_call
    };

    let run_body = if wrap_ok {
        quote! { Ok(#fn_call) }
    } else {
        quote! { #fn_call }
    };

    let params_type = if params.is_empty() {
        quote! { () }
    } else {
        quote! { #params_struct }
    };
    let destructure = if params.is_empty() {
        quote! { let _: () = params; }
    } else {
        quote! { let #params_struct { #(#param_names),* } = params; }
    };
    let parameter_names = params.iter().map(|(name, _)| name.unraw().to_string());
    let parameters_method = quote! {
        fn parameters(&self) -> &'static [&'static str] {
            &[#(#parameter_names),*]
        }
    };
    let run_methods = if is_async {
        quote! {
            #parameters_method

            fn is_async(&self) -> bool {
                true
            }

            fn run(
                &self,
                params: #params_type,
            ) -> #core_path::error::RustvelloResult<#result_type> {
                #core_path::task::block_on_task_future(
                    #core_path::task::Task::run_async(self, params),
                )
            }

            fn run_async(
                &self,
                params: #params_type,
            ) -> #core_path::task::TaskFuture<'_, #result_type> {
                #destructure
                ::std::boxed::Box::pin(async move { #run_body })
            }
        }
    } else {
        quote! {
            #parameters_method

            fn run(
                &self,
                params: #params_type,
            ) -> #core_path::error::RustvelloResult<#result_type> {
                #destructure
                #run_body
            }
        }
    };

    let generated = if params.is_empty() {
        generate_no_params(
            &func,
            vis,
            &task_struct,
            &fn_name_register,
            &core_path,
            &proto_path,
            &module_expr,
            fn_name_str.as_str(),
            &result_type,
            &config_body,
            &run_methods,
        )
    } else {
        generate_with_params(
            &func,
            vis,
            &task_struct,
            &params_struct,
            &fn_name_register,
            &core_path,
            &proto_path,
            &serde_path,
            serde_crate_str,
            &module_expr,
            fn_name_str.as_str(),
            &result_type,
            &config_body,
            &run_methods,
            &params,
        )
    };

    Ok(generated)
}

/// Reject unsupported function forms (unsafe, generic).
fn validate_function(func: &ItemFn) -> syn::Result<()> {
    if matches!(func.sig.safety, syn::Safety::Unsafe(_)) {
        return Err(syn::Error::new_spanned(
            &func.sig,
            "#[rustvello::task] does not support unsafe functions",
        ));
    }
    if !func.sig.generics.params.is_empty() {
        return Err(syn::Error::new_spanned(
            &func.sig.generics,
            "#[rustvello::task] does not support generic functions",
        ));
    }
    Ok(())
}

/// Validate key_arguments and disable_cache_args against actual function parameters.
fn validate_attrs_against_params(attrs: &TaskAttrs, func: &ItemFn) -> syn::Result<()> {
    let param_name_strs: Vec<String> = extract_params(func)?
        .iter()
        .map(|(name, _)| name.to_string())
        .collect();

    if let Some(ref keys) = attrs.key_arguments {
        for key in keys {
            if !param_name_strs.contains(key) {
                return Err(syn::Error::new(
                    func.sig.ident.span(),
                    format!(
                        "key_arguments entry `{key}` does not match any function parameter. \
                         Valid parameters: {}",
                        param_name_strs.join(", ")
                    ),
                ));
            }
        }
    }

    if let Some(ref args) = attrs.disable_cache_args {
        for arg in args {
            if !param_name_strs.contains(arg) {
                return Err(syn::Error::new(
                    func.sig.ident.span(),
                    format!(
                        "disable_cache_args entry `{arg}` does not match any function parameter. \
                         Valid parameters: {}",
                        param_name_strs.join(", ")
                    ),
                ));
            }
        }
    }
    validate_rate(attrs).map_err(|error| syn::Error::new(func.sig.ident.span(), error))
}

/// Check the rate limit together with the options it depends on.
fn validate_rate(attrs: &TaskAttrs) -> Result<(), RateLimitError> {
    let mut config = TaskConfig::default();
    config.rate_limit = attrs.rate.limit;
    config.rate_limit_by = attrs.rate.by.unwrap_or_default();
    config.rate_limit_burst = attrs.rate.burst;
    config.key_arguments = attrs.key_arguments.clone().unwrap_or_default();
    if attrs.concurrency.as_deref() == Some("task") {
        config.concurrency_control = ConcurrencyControlType::Task;
    }
    config.rate_policy().map(|_| ())
}

/// Generate the task implementation for a zero-parameter function.
#[allow(clippy::too_many_arguments)]
fn generate_no_params(
    func: &ItemFn,
    vis: &syn::Visibility,
    task_struct: &Ident,
    fn_name_register: &Ident,
    core_path: &proc_macro2::TokenStream,
    proto_path: &proc_macro2::TokenStream,
    module_expr: &proc_macro2::TokenStream,
    fn_name_str: &str,
    result_type: &proc_macro2::TokenStream,
    config_body: &proc_macro2::TokenStream,
    run_methods: &proc_macro2::TokenStream,
) -> proc_macro2::TokenStream {
    quote! {
        #func

        #vis struct #task_struct {
            task_id: #proto_path::identifiers::TaskId,
            config: #proto_path::config::TaskConfig,
        }

        impl #task_struct {
            /// Create a new instance with the default task ID and config.
            pub fn new() -> Self {
                Self {
                    task_id: #proto_path::identifiers::TaskId::new(#module_expr, #fn_name_str),
                    config: #config_body,
                }
            }
        }

        impl Default for #task_struct {
            fn default() -> Self {
                Self::new()
            }
        }

        impl #core_path::task::Task for #task_struct {
            type Params = ();
            type Result = #result_type;

            fn task_id(&self) -> &#proto_path::identifiers::TaskId {
                &self.task_id
            }

            fn config(&self) -> &#proto_path::config::TaskConfig {
                &self.config
            }

            #run_methods
        }

        fn #fn_name_register(
            registry: &mut #core_path::task::TaskRegistry,
        ) -> #core_path::error::RustvelloResult<()> {
            registry.register_typed(#task_struct::new())
        }

        ::rustvello::__private::inventory::submit! {
            ::rustvello::__private::TaskEntry {
                register_fn: #fn_name_register,
            }
        }
    }
}

/// Generate the task implementation for a function with parameters.
#[allow(clippy::too_many_arguments)]
fn generate_with_params(
    func: &ItemFn,
    vis: &syn::Visibility,
    task_struct: &Ident,
    params_struct: &Ident,
    fn_name_register: &Ident,
    core_path: &proc_macro2::TokenStream,
    proto_path: &proc_macro2::TokenStream,
    serde_path: &proc_macro2::TokenStream,
    serde_crate_str: &str,
    module_expr: &proc_macro2::TokenStream,
    fn_name_str: &str,
    result_type: &proc_macro2::TokenStream,
    config_body: &proc_macro2::TokenStream,
    run_methods: &proc_macro2::TokenStream,
    params: &[(Ident, Type)],
) -> proc_macro2::TokenStream {
    let param_fields: Vec<_> = params
        .iter()
        .map(|(name, ty)| quote! { pub #name: #ty })
        .collect();

    quote! {
        #func

        #[derive(Debug, Clone, #serde_path::Serialize, #serde_path::Deserialize)]
        #[serde(crate = #serde_crate_str)]
        #vis struct #params_struct {
            #(#param_fields,)*
        }

        #vis struct #task_struct {
            task_id: #proto_path::identifiers::TaskId,
            config: #proto_path::config::TaskConfig,
        }

        impl #task_struct {
            /// Create a new instance with the default task ID and config.
            pub fn new() -> Self {
                Self {
                    task_id: #proto_path::identifiers::TaskId::new(#module_expr, #fn_name_str),
                    config: #config_body,
                }
            }
        }

        impl Default for #task_struct {
            fn default() -> Self {
                Self::new()
            }
        }

        impl #core_path::task::Task for #task_struct {
            type Params = #params_struct;
            type Result = #result_type;

            fn task_id(&self) -> &#proto_path::identifiers::TaskId {
                &self.task_id
            }

            fn config(&self) -> &#proto_path::config::TaskConfig {
                &self.config
            }

            #run_methods
        }

        fn #fn_name_register(
            registry: &mut #core_path::task::TaskRegistry,
        ) -> #core_path::error::RustvelloResult<()> {
            registry.register_typed(#task_struct::new())
        }

        ::rustvello::__private::inventory::submit! {
            ::rustvello::__private::TaskEntry {
                register_fn: #fn_name_register,
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn extract_params(func: &ItemFn) -> syn::Result<Vec<(Ident, Type)>> {
    func.sig
        .inputs
        .iter()
        .map(|arg| match arg {
            FnArg::Typed(pat_type) => {
                let name = match &*pat_type.pat {
                    Pat::Ident(pi) => pi.ident.clone(),
                    _ => {
                        return Err(syn::Error::new_spanned(
                            pat_type,
                            "expected a simple parameter name",
                        ))
                    }
                };
                Ok((name, (*pat_type.ty).clone()))
            }
            FnArg::Receiver(r) => Err(syn::Error::new_spanned(
                r,
                "#[rustvello::task] functions cannot take self",
            )),
        })
        .collect()
}

/// Parse the return type. Returns (inner_type, should_wrap_in_ok).
///
/// - `-> i32` → `(i32, true)` — body will be wrapped in `Ok(...)`
/// - `-> Result<i32, _>` → `(i32, false)` — body returned as-is
/// - `-> RustvelloResult<i32>` → `(i32, false)` — body returned as-is
/// - (no return) → `((), true)`
#[allow(clippy::unnecessary_wraps)]
fn parse_return_type(ret: &ReturnType) -> syn::Result<(proc_macro2::TokenStream, bool)> {
    match ret {
        ReturnType::Default => Ok((quote! { () }, true)),
        ReturnType::Type(_, ty) => {
            if let Some(inner) = unwrap_result_type(ty) {
                Ok((quote! { #inner }, false))
            } else {
                Ok((quote! { #ty }, true))
            }
        }
    }
}

/// If the type looks like `Result<T, _>` or `RustvelloResult<T>`, extract T.
fn unwrap_result_type(ty: &Type) -> Option<&Type> {
    let Type::Path(tp) = ty else { return None };
    let last = tp.path.segments.last()?;
    let name = last.ident.to_string();
    if name != "Result" && name != "RustvelloResult" {
        return None;
    }
    let PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };
    match args.args.first()? {
        GenericArgument::Type(inner) => Some(inner),
        _ => None,
    }
}

fn build_config(
    attrs: &TaskAttrs,
    proto_path: &proc_macro2::TokenStream,
    is_async: bool,
) -> proc_macro2::TokenStream {
    let base = quote! { let mut config = #proto_path::config::TaskConfig::default(); };
    let mut setters = Vec::new();

    if let Some(retries) = attrs.max_retries {
        setters.push(quote! { config.max_retries = #retries; });
    }

    if let Some(ref cc) = attrs.concurrency {
        let variant = concurrency_variant(cc);
        setters.push(quote! {
            config.concurrency_control = #proto_path::status::ConcurrencyControlType::#variant;
        });
    }

    if let Some(ref rc) = attrs.registration_concurrency {
        let variant = concurrency_variant(rc);
        setters.push(quote! {
            config.registration_concurrency = #proto_path::status::ConcurrencyControlType::#variant;
        });
    }

    if let Some(ref keys) = attrs.key_arguments {
        setters.push(quote! {
            config.key_arguments = vec![#(#keys.to_string()),*];
        });
    }

    if let Some(cache) = attrs.cache_results {
        setters.push(quote! { config.cache_results = #cache; });
    }

    if let Some(blocking) = attrs.blocking {
        setters.push(quote! { config.blocking = #blocking; });
    }

    if let Some(ref queue) = attrs.queue {
        setters.push(quote! { config.queue = #queue.to_string(); });
    }

    if let Some(priority) = attrs.priority {
        setters.push(quote! { config.priority = #priority; });
    }

    if attrs.is_workflow_task {
        // Synchronous workflow bodies block on child results, so they need a
        // blocking thread; async workflow bodies await them on the runtime.
        let blocking = !is_async;
        setters.push(quote! {
            config.is_workflow_task = true;
            config.blocking = #blocking;
        });
    }

    if let Some(ref args) = attrs.disable_cache_args {
        setters.push(quote! {
            config.disable_cache_args = vec![#(#args.to_string()),*];
        });
    }

    if let Some(ref errors) = attrs.retry_for_errors {
        setters.push(quote! {
            config.retry_for_errors = vec![#(#errors.to_string()),*];
        });
    }

    if let Some(raise) = attrs.on_diff_non_key_args_raise {
        setters.push(quote! { config.on_diff_non_key_args_raise = #raise; });
    }

    if let Some(batch) = attrs.parallel_batch_size {
        setters.push(quote! { config.parallel_batch_size = #batch; });
    }

    let retry = &attrs.retry;
    if let Some(ms) = retry.retry_delay_ms {
        setters.push(quote! { config.retry_delay_ms = #ms; });
    }
    if let Some(ms) = retry.retry_max_delay_ms {
        setters.push(quote! { config.retry_max_delay_ms = #ms; });
    }
    if let Some(factor) = retry.retry_backoff {
        setters.push(quote! { config.retry_backoff = #factor; });
    }
    if let Some(ref jitter) = retry.retry_jitter {
        let variant = match jitter.as_str() {
            "none" => quote! { None },
            "full" => quote! { Full },
            _ => quote! { Equal },
        };
        setters.push(quote! {
            config.retry_jitter = #proto_path::config::RetryJitter::#variant;
        });
    }
    if let Some(ms) = retry.timeout_ms {
        setters.push(quote! { config.timeout_ms = ::core::option::Option::Some(#ms); });
    }
    if let Some(flag) = retry.retry_on_timeout {
        setters.push(quote! { config.retry_on_timeout = #flag; });
    }
    if let Some(ms) = retry.timeout_grace_ms {
        setters.push(quote! { config.timeout_grace_ms = #ms; });
    }
    if let Some(limit) = retry.max_recoveries {
        setters.push(quote! { config.max_recoveries = ::core::option::Option::Some(#limit); });
    }
    if let Some(ref mode) = attrs.on_concurrency_limit {
        let variant = if mode == "wait" {
            quote! { Wait }
        } else {
            quote! { Skip }
        };
        setters.push(quote! {
            config.on_concurrency_limit = #proto_path::config::OnConcurrencyLimit::#variant;
        });
    }
    if let Some(limit) = attrs.rate.limit {
        let limit = limit.to_string();
        setters.push(quote! {
            config.rate_limit = ::core::option::Option::Some(
                #limit.parse().expect("checked when it was compiled"),
            );
        });
    }
    if attrs.rate.by == Some(RateLimitBy::Keys) {
        setters.push(quote! {
            config.rate_limit_by = #proto_path::rate::RateLimitBy::Keys;
        });
    }
    if let Some(burst) = attrs.rate.burst {
        setters.push(quote! {
            config.rate_limit_burst = ::core::option::Option::Some(#burst);
        });
    }

    quote! {
        {
            #base
            #(#setters)*
            config
        }
    }
}

fn concurrency_variant(s: &str) -> proc_macro2::TokenStream {
    match s {
        "unlimited" => quote! { Unlimited },
        "task" => quote! { Task },
        "argument" => quote! { Argument },
        "none" => quote! { None },
        _ => unreachable!("validated in parse"),
    }
}

fn to_pascal_case(s: &str) -> String {
    s.split('_')
        .map(|word| {
            let mut chars = word.chars();
            match chars.next() {
                None => String::new(),
                Some(first) => first.to_uppercase().collect::<String>() + chars.as_str(),
            }
        })
        .collect()
}

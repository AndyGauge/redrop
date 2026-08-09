//! Proc-macro implementation crate for `redrop`. Depend on `redrop`, not this crate, directly.

use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, ImplItem, ItemImpl};

/// Turns an inherent `impl` block containing `async fn async_drop(&mut self)` into a type that
/// is cleaned up asynchronously: the generated synchronous `Drop::drop` takes ownership of the
/// value (via `Default`) and hands its `async_drop()` future to redrop's collector instead of
/// running it in place.
///
/// ```ignore
/// #[redrop::async_drop]
/// impl Connection {
///     async fn async_drop(&mut self) {
///         self.socket.shutdown().await.ok();
///     }
/// }
/// ```
///
/// Requirements on the annotated type: `Default + Send + 'static`. `Default` is needed because
/// `Drop::drop` only receives `&mut self`; the macro uses `mem::take` to move an owned copy out
/// so its async cleanup can run after `drop` returns. `Send + 'static` is needed so the resulting
/// future can be queued and polled by redrop's collector.
///
/// # `#[async_drop(journal)]`
///
/// Requires the `journal` feature on `redrop`. In addition to the requirements above, the type
/// must implement `serde::Serialize + serde::de::DeserializeOwned`. The value taken by
/// `mem::take` is serialized eagerly (before its `async_drop` future is even queued), so that if
/// `redrop::shutdown_with_timeout` gives up while this value's cleanup is still outstanding, that
/// serialized snapshot — not the live future — is what gets written to the journal for recovery
/// on the next run. See the `redrop::journal` module for the full picture.
///
/// ```ignore
/// #[derive(Default, serde::Serialize, serde::Deserialize)]
/// struct Connection { id: u64 }
///
/// #[redrop::async_drop(journal)]
/// impl Connection {
///     async fn async_drop(&mut self) {
///         // ...
///     }
/// }
/// ```
#[proc_macro_attribute]
pub fn async_drop(attr: TokenStream, item: TokenStream) -> TokenStream {
    let journal = if attr.is_empty() {
        false
    } else {
        match syn::parse::<syn::Ident>(attr) {
            Ok(ident) if ident == "journal" => true,
            Ok(other) => {
                return syn::Error::new_spanned(
                    other,
                    "#[redrop::async_drop(...)] only accepts `journal`, e.g. \
                     `#[redrop::async_drop(journal)]` — for the plain case, leave off the \
                     parentheses entirely",
                )
                .to_compile_error()
                .into();
            }
            Err(e) => return e.to_compile_error().into(),
        }
    };

    let input = parse_macro_input!(item as ItemImpl);

    if let Some((_, trait_path, _)) = &input.trait_ {
        return syn::Error::new_spanned(
            trait_path,
            "#[redrop::async_drop] must be applied to an inherent `impl Type { .. }` block, \
             not a trait impl",
        )
        .to_compile_error()
        .into();
    }

    let async_drop_fn = input.items.iter().find_map(|item| match item {
        ImplItem::Fn(f) if f.sig.ident == "async_drop" => Some(f),
        _ => None,
    });

    let Some(async_drop_fn) = async_drop_fn else {
        return syn::Error::new_spanned(
            &input,
            "#[redrop::async_drop] requires an `async fn async_drop(&mut self)` inside this impl block",
        )
        .to_compile_error()
        .into();
    };

    if async_drop_fn.sig.asyncness.is_none() {
        return syn::Error::new_spanned(
            &async_drop_fn.sig,
            "`async_drop` must be declared `async fn`",
        )
        .to_compile_error()
        .into();
    }

    let takes_mut_self = matches!(
        async_drop_fn.sig.inputs.first(),
        Some(syn::FnArg::Receiver(r)) if r.reference.is_some() && r.mutability.is_some()
    );
    if !takes_mut_self || async_drop_fn.sig.inputs.len() != 1 {
        return syn::Error::new_spanned(
            &async_drop_fn.sig,
            "`async_drop` must have exactly the signature `async fn async_drop(&mut self)`",
        )
        .to_compile_error()
        .into();
    }

    let self_ty = &input.self_ty;
    let (impl_generics, _ty_generics, where_clause) = input.generics.split_for_impl();

    let drop_body = if journal {
        quote! {
            let __redrop_owned: #self_ty = ::core::mem::take(self);
            ::redrop::journal::enqueue_tracked(__redrop_owned);
        }
    } else {
        quote! {
            let __redrop_owned: #self_ty = ::core::mem::take(self);
            // Built here, synchronously, before the value is ever handed to `enqueue` or
            // captured by the `async move` block below -- see `Guard`'s docs for why that
            // ordering matters (it's what keeps an abandoned, never-finished future from
            // re-diverting its captured value into the collector forever).
            let mut __redrop_guard = ::redrop::__private::Guard::new(__redrop_owned);
            ::redrop::enqueue(async move {
                let _ = __redrop_guard.get_mut().async_drop().await;
            });
        }
    };

    let journal_impl = journal.then(|| {
        quote! {
            #[automatically_derived]
            impl #impl_generics ::redrop::journal::Journaled for #self_ty #where_clause {
                fn type_tag() -> &'static str {
                    ::core::any::type_name::<#self_ty>()
                }

                fn run(self) -> ::redrop::__private::BoxFuture<'static, ()> {
                    // Guard built synchronously, before the `async move` block -- see `Guard`'s
                    // docs; the boxed future returned here may be dropped without ever being
                    // polled (e.g. abandoned in the collector queue), and the guard has to
                    // already be in place for that case too, not just the "polled but never
                    // finishes" one.
                    let mut __redrop_guard = ::redrop::__private::Guard::new(self);
                    ::std::boxed::Box::pin(async move {
                        let _ = __redrop_guard.get_mut().async_drop().await;
                    })
                }
            }
        }
    });

    let expanded = quote! {
        #input

        #journal_impl

        #[automatically_derived]
        impl #impl_generics ::core::ops::Drop for #self_ty #where_clause {
            fn drop(&mut self) {
                // This impl runs twice per value: once synchronously when the value is first
                // dropped (we divert to the async collector below), and once more when the
                // future we queued finishes and drops its owned copy for real. `is_finalizing`
                // tells the two apart so the second pass just returns and lets Rust's normal
                // per-field drop glue run, instead of re-queuing forever.
                if ::redrop::__private::is_finalizing() {
                    return;
                }
                #drop_body
            }
        }
    };

    expanded.into()
}

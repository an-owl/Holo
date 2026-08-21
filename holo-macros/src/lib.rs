use proc_macro::TokenStream;
use quote::{ToTokens, TokenStreamExt, quote};
use syn::parse::{Parse, ParseStream};
use syn::spanned::Spanned;
use syn::{Expr, Ident, ItemEnum, Meta, Token, Variant, Visibility};

#[proc_macro_attribute]
pub fn command_set(attr: TokenStream, item: TokenStream) -> TokenStream {
    let mut cs: CommandSetParser = syn::parse_macro_input!(item as CommandSetParser);

    let Ok(output_name): Result<CommandSetManifest, _> = syn::parse(attr) else {
        return quote! {compile_error!("`command_set` requires a manifest identifier")}.into();
    };
    cs.cmd_struct_ident = Some(output_name);

    cs.to_token_stream().into()
}

struct CommandSetManifest {
    vis: Option<Visibility>,
    name: Ident,
}

impl Parse for CommandSetManifest {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        Ok(Self {
            vis: input.parse().ok(),
            name: input.parse()?,
        })
    }
}

impl ToTokens for CommandSetManifest {
    fn to_tokens(&self, tokens: &mut proc_macro2::TokenStream) {
        let name = &self.name;
        let vis = &self.vis;

        tokens.append_all(quote! {
            #vis const #name
        })
    }
}

struct CommandSetParser {
    cmd_struct_ident: Option<CommandSetManifest>,
    en: ItemEnum,
    attrs: Vec<(usize, CmdAttrs)>,
}

impl CommandSetParser {
    fn parse_attributes(&mut self) -> Result<(), syn::Error> {
        for variant in &mut self.en.variants {
            let opcode = Self::get_lit_int(variant)?;

            let mut ignored_attrs = Vec::new();
            for attr in std::mem::take(&mut variant.attrs) {
                if CmdAttrs::is_attr(&attr) {
                    match attr.meta {
                        Meta::Path(_) => self.attrs.push((opcode, CmdAttrs::no_args())),
                        Meta::List(_) => self.attrs.push((opcode, attr.parse_args()?)),
                        Meta::NameValue(_) => {
                            return Err(syn::Error::new(attr.span(), "Invalid attribute format"));
                        }
                    }
                } else {
                    ignored_attrs.push(attr);
                }
            }
            variant.attrs = ignored_attrs;
        }
        Ok(())
    }

    fn get_lit_int(variant: &Variant) -> Result<usize, syn::Error> {
        let expr = variant.discriminant.clone().unwrap().1;
        let Expr::Lit(expr_lit) = expr else {
            return Err(syn::Error::new(
                variant.span(),
                "Command opcode requires literal opcode value",
            ));
        };
        let syn::Lit::Int(int) = expr_lit.lit else {
            return Err(syn::Error::new(
                expr_lit.span(),
                "Command opcode must be integer",
            ));
        };

        int.base10_parse()
    }
}

impl Parse for CommandSetParser {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut this = Self {
            cmd_struct_ident: None,
            en: input.parse()?,
            attrs: Vec::new(),
        };
        this.parse_attributes()?;
        Ok(this)
    }
}

impl ToTokens for CommandSetParser {
    fn to_tokens(&self, tokens: &mut proc_macro2::TokenStream) {
        // Dump the enum with stripped attrs
        self.en.to_tokens(tokens);

        let empty_manafest_body =
            quote! {[::holo_nvme::nvm::command::CommandsAndEffectsField::empty();256]};
        let manifest_item = self.cmd_struct_ident.as_ref().unwrap();

        let (opcode, properties): (Vec<_>, Vec<_>) = self.attrs.clone().into_iter().unzip();

        let opcode = opcode.iter();
        let properties = properties.iter();

        tokens.append_all(quote! {
            #manifest_item: [::holo_nvme::nvm::command::CommandsAndEffectsField;256] = {
                let mut held = #empty_manafest_body;

                #(held[#opcode] = ::holo_nvme::nvm::command::CommandsAndEffectsField::new(#properties);)*

                held
            };
        })
    }
}

#[derive(Clone)]
struct CmdAttrs {
    bits: Vec<syn::Path>,
    cmd_restrictions: Option<syn::Path>,
    relaxed_restrictions: Option<syn::Path>,
}

impl CmdAttrs {
    const IDENTIFIER: &'static str = "cmd";

    fn is_attr(attr: &syn::Attribute) -> bool {
        attr.path().is_ident(Self::IDENTIFIER)
    }

    fn no_args() -> Self {
        Self {
            bits: vec![
                syn::parse2(
                    quote! { ::holo_nvme::nvm::command::CommandsAndEffectsBits::SUPPORTED },
                )
                .unwrap(),
            ],
            cmd_restrictions: None,
            relaxed_restrictions: None,
        }
    }
}

impl Parse for CmdAttrs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut bits = Vec::new();

        bits.push(
            syn::parse2(quote! { ::holo_nvme::nvm::command::CommandsAndEffectsBits::SUPPORTED })
                .unwrap(),
        );

        if input.is_empty() {
            return Ok(Self {
                bits,
                cmd_restrictions: None,
                relaxed_restrictions: None,
            });
        }

        loop {
            let bit: syn::Path = input.parse()?;
            bits.push(bit);
            if input.peek(Token![,]) || input.is_empty() {
                break;
            }
            let _: Token![|] = input.parse()?;
        }

        let cmd_restrictions = if !input.is_empty() {
            let _: Token![,] = input.parse()?;
            Some(input.parse()?)
        } else {
            None
        };

        let relaxed_restrictions = if !input.is_empty() {
            let _: Token![,] = input.parse()?;
            Some(input.parse()?)
        } else {
            None
        };

        Ok(Self {
            bits,
            cmd_restrictions,
            relaxed_restrictions,
        })
    }
}

impl ToTokens for CmdAttrs {
    fn to_tokens(&self, tokens: &mut proc_macro2::TokenStream) {
        let bits = self.bits.clone();
        let bits = bits.iter();
        let bits = quote!(#(#bits.bits())|*);

        let restrictions = self
            .cmd_restrictions
            .clone()
            .map(|e| e.to_token_stream())
            .unwrap_or(quote! {::holo_nvme::nvm::controller::processing::admin::log_page::CommandSubmissionAndExecution::NoRestriction});

        let relaxed = self.relaxed_restrictions.clone()
            .map(|e| e.to_token_stream())
            .unwrap_or(quote! {::holo_nvme::nvm::controller::processing::admin::log_page::CommandSubmissionAndExecutionRelaxations::NoRecommendation});

        tokens.append_all(quote! {
            ::holo_nvme::nvm::controller::processing::admin::log_page::CommandsAndEffectsBits::from_bits_truncate(#bits),#restrictions,#relaxed
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::{CmdAttrs, CommandSetManifest, CommandSetParser};
    use quote::{ToTokens, quote};

    #[test]
    fn parse_cmd_set_simple() {
        let mut csp: CommandSetParser = syn::parse2(quote! {
            enum Foo {
                One = 1,
                Two = 2,
                Three = 3,
            }
        })
        .unwrap();

        csp.cmd_struct_ident = Some(syn::parse2(quote! {Hello}).unwrap());
    }

    #[test]
    fn cmd_attrs() {
        let cmd_attrs: CmdAttrs = syn::parse2(quote! {CommandsAndEffectsBits::USER_DATA_CHANGE | CommandsAndEffectsBits::NAMESPACE_SCOPE, CommandSubmissionAndExecution::NoRestriction, CommandSubmissionAndExecutionRelaxations::NoRecommendation}).unwrap();
        let ts = cmd_attrs.to_token_stream();

        println!("{:#?}", ts.to_string());
    }

    #[test]
    fn cmd_attrs_non_full() {
        let cmd_attrs: CmdAttrs = syn::parse2(quote! {CommandsAndEffectsBits::USER_DATA_CHANGE | CommandsAndEffectsBits::NAMESPACE_SCOPE}).unwrap();
        let ts = cmd_attrs.to_token_stream();

        println!("{:#?}", ts.to_string());
    }

    #[test]
    fn parse_cmd_set_with_attrs() {
        let mut csp: CommandSetParser = syn::parse2(quote! {
            enum Foo {
                #[cmd(CommandsAndEffectsBits::USER_DATA_CHANGE)]
                One = 1,
                #[cmd(CommandsAndEffectsBits::USER_DATA_CHANGE | CommandsAndEffectsBits::NAMESPACE_SCOPE)]
                Two = 2,
                #[cmd(CommandsAndEffectsBits::SUPPORTED,CommandSubmissionAndExecutionRelaxations::NoRecommendation)]
                Three = 3,
                #[cmd(CommandsAndEffectsBits::SUPPORTED,CommandSubmissionAndExecutionRelaxations::NoRecommendation, CommandSubmissionAndExecutionRelaxations::NoRecommendation)]
                Four = 4,
            }
        })
            .unwrap();

        csp.cmd_struct_ident = Some(syn::parse2(quote! {Hello}).unwrap());

        println!("{}", csp.into_token_stream());
    }

    #[test]
    fn attr_count_ok() {
        let mut csp: CommandSetParser = syn::parse2(quote! {
            enum Foo {
                #[cmd(CommandsAndEffectsBits::USER_DATA_CHANGE)]
                One = 1,
                #[cmd(CommandsAndEffectsBits::USER_DATA_CHANGE | CommandsAndEffectsBits::NAMESPACE_SCOPE)]
                Two = 2,
                #[cmd(CommandsAndEffectsBits::SUPPORTED,CommandSubmissionAndExecutionRelaxations::NoRecommendation)]
                Three = 3,
                #[cmd(CommandsAndEffectsBits::SUPPORTED,CommandSubmissionAndExecutionRelaxations::NoRecommendation, CommandSubmissionAndExecutionRelaxations::NoRecommendation)]
                Four = 4,
            }
        })
            .unwrap();

        csp.cmd_struct_ident = Some(syn::parse2(quote! {Hello}).unwrap());
        assert_eq!(csp.attrs.len(), 4);
    }

    #[test]
    fn cmd_no_arg() {
        let mut csp: CommandSetParser = syn::parse2(quote! {
            enum Foo {
                #[cmd]
                One = 1,
                Two = 2,
                Three = 3,
                Four = 4,
            }
        })
        .unwrap();
        csp.cmd_struct_ident = Some(syn::parse2(quote! {Hello}).unwrap());
    }

    #[test]
    fn parse_manifest_with_visibility() {
        let t: CommandSetManifest = syn::parse2(quote! {pub Hello}).unwrap();
        assert!(t.vis.is_some());

        let t: CommandSetManifest = syn::parse2(quote! {pub(crate) Hello}).unwrap();
        assert!(t.vis.is_some());
    }
}

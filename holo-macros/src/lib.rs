use proc_macro::TokenStream;
use quote::{ToTokens, TokenStreamExt, quote};
use syn::parse::{Parse, ParseStream};
use syn::spanned::Spanned;
use syn::{Expr, Ident, ItemEnum, Token, Variant};

#[proc_macro_attribute]
pub fn command_set(attr: TokenStream, item: TokenStream) -> TokenStream {
    let mut cs: CommandSetParser = syn::parse_macro_input!(item as CommandSetParser);
    let output_name: Ident = syn::parse_macro_input!(attr as Ident);

    cs.cmd_struct_ident = Some(output_name);

    cs.to_token_stream().into()
}

struct CommandSetParser {
    cmd_struct_ident: Option<Ident>,
    en: ItemEnum,
    disable: Vec<usize>,
    attrs: Vec<(usize, CmdAttrs)>,
}

impl CommandSetParser {
    fn parse_attributes(&mut self) -> Result<(), syn::Error> {
        for variant in &mut self.en.variants {
            let opcode = Self::get_lit_int(variant)?;

            let mut ignored_attrs = Vec::new();
            for attr in std::mem::take(&mut variant.attrs) {
                if CommandDisable::is_attr(&attr) {
                    println!("Is disabled");
                    // We don't need any more info except which commands to disable.
                    self.disable.push(opcode);
                }
                if CmdAttrs::is_attr(&attr) {
                    self.attrs.push((opcode, attr.parse_args()?));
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
            disable: Vec::new(),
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

        let empty_manafest_body = quote! {[::holo_nvme::nvm::controller::processing::admin::log_page::CommandsAndEffectsBits::empty();256]};
        let manafest_name = self.cmd_struct_ident.clone().unwrap();

        let (opcode, properties): (Vec<_>, Vec<_>) = self
            .attrs
            .clone()
            .into_iter()
            .filter(|(opcode, _)| !self.disable.contains(opcode))
            .unzip();

        let opcode = opcode.iter();
        let properties = properties.iter();

        tokens.append_all(quote! {
            const #manafest_name = {
                let mut held = #empty_manafest_body;

                #(held[#opcode] = CommandsAndEffectsField::new(#properties);)*

                held
            };
        })
    }
}

struct CommandDisable {}

impl CommandDisable {
    const IDENTIFIER: &'static str = "cmd_disable";

    fn is_attr(attr: &syn::Attribute) -> bool {
        attr.path().is_ident(Self::IDENTIFIER)
    }
}

#[derive(Clone)]
struct CmdAttrs {
    bits: Vec<syn::Path>,
    cmd_restrictions: Option<syn::Path>,
    relaxed_restrictions: Option<syn::Path>,
}

impl CmdAttrs {
    const IDENTIFIER: &'static str = "cmd_attr";

    fn is_attr(attr: &syn::Attribute) -> bool {
        attr.path().is_ident(Self::IDENTIFIER)
    }
}

impl Parse for CmdAttrs {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut bits = Vec::new();
        println!("Starting parsing");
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
    use crate::{CmdAttrs, CommandSetParser};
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

        csp.cmd_struct_ident = Some(quote::format_ident!("Hello"));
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
                #[cmd_attr(CommandsAndEffectsBits::USER_DATA_CHANGE)]
                One = 1,
                #[cmd_attr(CommandsAndEffectsBits::USER_DATA_CHANGE | CommandsAndEffectsBits::NAMESPACE_SCOPE)]
                Two = 2,
                #[cmd_attr(CommandsAndEffectsBits::SUPPORTED,CommandSubmissionAndExecutionRelaxations::NoRecommendation)]
                Three = 3,
                #[cmd_attr(CommandsAndEffectsBits::SUPPORTED,CommandSubmissionAndExecutionRelaxations::NoRecommendation, CommandSubmissionAndExecutionRelaxations::NoRecommendation)]
                Four = 4,
            }
        })
            .unwrap();

        csp.cmd_struct_ident = Some(quote::format_ident!("Hello"));

        println!("{}", csp.into_token_stream());
    }
}

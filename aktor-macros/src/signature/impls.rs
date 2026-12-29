use super::*;
use crate::names;

impl VisitMut for Inputs<'_> {
    fn visit_type_mut(&mut self, ty: &mut Type) {
        if let Type::ImplTrait(opaque) = ty {
            visit_mut::visit_type_impl_trait_mut(self, opaque);

            let name = names::binding(self.reserved, &self.name);
            let bounds = &opaque.bounds;
            let mut parameter: TypeParam = parse_quote!(#name: #bounds);
            prepare::require_static(&mut parameter.bounds, opaque.impl_token.span);

            self.parameters.push(parameter);
            *ty = parse_quote!(#name);
        } else {
            visit_mut::visit_type_mut(self, ty);
        }
    }
}

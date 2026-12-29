use pgmt::catalog::dependency::Dependency;
use pgmt::catalog::target::AttrTarget;

/// What an object uses, each thing once, whichever part of it does.
pub fn uses(dependencies: &[Dependency]) -> Vec<AttrTarget> {
    let mut used: Vec<AttrTarget> = Vec::new();
    for dependency in dependencies {
        if !used.contains(&dependency.on) {
            used.push(dependency.on.clone());
        }
    }
    used
}

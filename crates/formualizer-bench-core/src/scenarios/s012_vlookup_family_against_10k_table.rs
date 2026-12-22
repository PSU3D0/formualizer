use super::{
    EditPlan, Scenario, ScenarioBuildCtx, ScenarioFixture, ScenarioInvariant, ScenarioPhase,
    ScenarioScale, ScenarioTag, common::ScaleState, lookup_family,
};
use anyhow::Result;

const LOOKUP_ROWS: u32 = 10_000;

#[derive(Default)]
pub struct S012VlookupFamilyAgainst10kTable {
    scale: ScaleState,
}

impl S012VlookupFamilyAgainst10kTable {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn rows(scale: ScenarioScale) -> u32 {
        lookup_family::rows(scale)
    }
}

impl Scenario for S012VlookupFamilyAgainst10kTable {
    fn id(&self) -> &'static str {
        "s012-vlookup-family-against-10k-table"
    }

    fn description(&self) -> &'static str {
        "VLOOKUP formula family against a shared 10k-row lookup table."
    }

    fn tags(&self) -> &'static [ScenarioTag] {
        &[ScenarioTag::LookupHeavy, ScenarioTag::SingleCellEdit]
    }

    fn build_fixture(&self, ctx: &ScenarioBuildCtx) -> Result<ScenarioFixture> {
        self.scale.set(ctx.scale);
        Ok(lookup_family::fixture(
            ctx,
            self.id(),
            LOOKUP_ROWS,
            lookup_family::vlookup,
        ))
    }

    fn edit_plan(&self) -> Option<EditPlan> {
        Some(lookup_family::edit_plan::<LOOKUP_ROWS>())
    }

    fn invariants(&self, phase: ScenarioPhase) -> Vec<ScenarioInvariant> {
        lookup_family::invariants(Self::rows(self.scale.get_or_small()), LOOKUP_ROWS, phase)
    }
}

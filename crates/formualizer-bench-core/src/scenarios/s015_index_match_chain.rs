use super::{
    EditPlan, Scenario, ScenarioBuildCtx, ScenarioFixture, ScenarioInvariant, ScenarioPhase,
    ScenarioScale, ScenarioTag, common::ScaleState, lookup_family,
};
use anyhow::Result;

const LOOKUP_ROWS: u32 = 1_000;

#[derive(Default)]
pub struct S015IndexMatchChain {
    scale: ScaleState,
}

impl S015IndexMatchChain {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn rows(scale: ScenarioScale) -> u32 {
        lookup_family::rows(scale)
    }
}

impl Scenario for S015IndexMatchChain {
    fn id(&self) -> &'static str {
        "s015-index-match-chain"
    }

    fn description(&self) -> &'static str {
        "INDEX/MATCH lookup family against a shared 1k-row lookup table."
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
            |row, lookup_rows| {
                format!(
                    "=INDEX(Lookup!$B$1:$B${lookup_rows}, MATCH(A{row}, Lookup!$A$1:$A${lookup_rows}, 0))"
                )
            },
        ))
    }

    fn edit_plan(&self) -> Option<EditPlan> {
        Some(lookup_family::edit_plan::<LOOKUP_ROWS>())
    }

    fn invariants(&self, phase: ScenarioPhase) -> Vec<ScenarioInvariant> {
        lookup_family::invariants(Self::rows(self.scale.get_or_small()), LOOKUP_ROWS, phase)
    }
}

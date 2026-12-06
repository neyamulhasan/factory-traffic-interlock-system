export function resolveInitialJunctionId(selectedId, junctions) {
  return selectedId || junctions[0]?.junction_id || ''
}

// Mirrors src/layout.rs: small = under a quarter of target; advise when more than half are small.
function advise(files, avgMb, targetMb) {
  const total = files * avgMb;
  const small = avgMb < targetMb / 4 ? files : 0;
  let advice = '';
  if (small * 2 > files && files > 1) {
    const ideal = Math.max(1, Math.floor(total / targetMb));
    advice = small + ' of ' + files + ' files are under a quarter of the ' + targetMb + ' MB target. Compact into about ' + ideal + ' file(s) to cut per-object requests and listing time.';
  }
  return { files, total_mb: total, small, advice };
}
if (typeof module !== 'undefined') module.exports = { advise };

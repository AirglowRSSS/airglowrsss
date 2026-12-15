"""
File names of FPI results (npz, log, summary plots) by sky-line tag.

The suffix names the emission line, not the filter-era tag:
    red   (630.0 nm): tags 'X', 'XR'  -> '_xr'
    green (557.7 nm): tags 'XG', 'G'  -> '_xg'

Historically the suffix was the tag in lower case, with no suffix for 'X'. So
about 15 years of red results are unsuffixed ('minime05_uao_20200101.npz'), and
'G' (uao, mid-2021) would have given '_g'. Readers should try every name in
npz_suffix_candidates(); writers use line_suffix().

LEGACY_UNSUFFIXED_RED_X keeps 'X' writing the unsuffixed name until the
existing unsuffixed red results in the bucket are renamed to '_xr' (P11). Set it
to False only together with that rename, so a reprocessed night does not end
up with both names.
"""

RED_LINE_TAGS = ('X', 'XR')      # 'X' predates filter wheels
GREEN_LINE_TAGS = ('XG', 'G')    # 'G' was used at uao in mid-2021
SKY_LINE_TAGS = RED_LINE_TAGS + GREEN_LINE_TAGS

RED_SUFFIX = '_xr'
GREEN_SUFFIX = '_xg'

LEGACY_UNSUFFIXED_RED_X = True


def line_of(sky_line_tag):
    """'red', 'green', or None for a tag that is not a sky line."""
    if sky_line_tag in RED_LINE_TAGS:
        return 'red'
    if sky_line_tag in GREEN_LINE_TAGS:
        return 'green'
    return None


def line_suffix(sky_line_tag):
    """Suffix written after 'instr_site_YYYYMMDD' for this tag."""
    if sky_line_tag == 'X' and LEGACY_UNSUFFIXED_RED_X:
        return ''
    line = line_of(sky_line_tag)
    if line == 'red':
        return RED_SUFFIX
    if line == 'green':
        return GREEN_SUFFIX
    return '_%s' % sky_line_tag.lower()


def npz_suffix_candidates(sky_line_tag):
    """Suffixes an existing file of this tag's line may carry, the current
    name first, then legacy names."""
    line = line_of(sky_line_tag)
    if line == 'red':
        names = [line_suffix(sky_line_tag), RED_SUFFIX, '']
    elif line == 'green':
        names = [GREEN_SUFFIX, '_g']
    else:
        names = [line_suffix(sky_line_tag)]
    return list(dict.fromkeys(names))


def instrsitedate(instr_name, site_name, datestr, sky_line_tag):
    """'minime05_uao_20221129' + line suffix: base name of npz, log and plots."""
    return '%s_%s_%s%s' % (instr_name, site_name, datestr, line_suffix(sky_line_tag))


def line_of_basename(basename):
    """Line of a results file from its name: '_xr'/'_x'/unsuffixed -> 'red',
    '_xg'/'_g' -> 'green'. Expects 'instr_site_YYYYMMDD[_suffix].ext'."""
    stem = basename.rsplit('/', 1)[-1].split('.', 1)[0].lower()
    parts = stem.split('_')
    if len(parts) < 4:
        return 'red'
    return {'xr': 'red', 'x': 'red', 'xg': 'green', 'g': 'green'}.get(parts[3])


def skyI_thresholds(instrument, sky_line_tag):
    """The low-skyI (OH contamination) thresholds [q=1, q=2] for this line, or None
    when the test does not apply. Red line only; XR uses its own thresholds,
    derived from XR data (P2), and instruments without them skip the test for XR
    (their X-era values flagged 28-55% of XR samples on minime05/10/11/12)."""
    if sky_line_tag not in RED_LINE_TAGS:
        return None
    if sky_line_tag == 'XR':
        return instrument.get('skyI_quality_thresh_XR')
    return instrument.get('skyI_quality_thresh')


def skyI_plot_thresholds(instrument, sky_line_tag):
    """skyI_thresholds for plotting: [nan, nan] (no lines) when the test does not apply."""
    t = skyI_thresholds(instrument, sky_line_tag)
    return [float('nan'), float('nan')] if t is None else t

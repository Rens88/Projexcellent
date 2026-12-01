# Projexcellent

Generate portfolio reports from project folders.

## What To Edit (Only 3 Things)

1. `projexcellent_config.json`
2. Your project folders in `Projecten/` (or the folder configured in `paths.projects_dir`)
3. Launcher script:
- Windows: `make_report.bat`
- macOS/Linux: `make_report.command`

## Quick Start

1. Edit `projexcellent_config.json` in the repo root.
2. Add your project folders under `Projecten/` (or configured path).
3. Run:

Windows:
```bat
make_report.bat
```

macOS/Linux:
```bash
./make_report.command
```

Outputs are written to `Reports/` (or configured `paths.reports_dir`).
Default report type comes from `runtime.default_report_type` in config.

## Run At Windows Startup (Optional)

To run the report script automatically when you log in on Windows:

1. Press `Windows + R`.
2. Type `shell:startup` and press Enter.
3. In the Startup folder that opens, create a shortcut to `make_report.bat` from this repo.
4. (Optional) Rename the shortcut to something recognizable, for example `Projexcellent Report`.

At next login, Windows will run that shortcut automatically.

## Assets Folder

Use `assets/` in the repo root for branding images:
- `assets/profile_photo.jpg`
- `assets/logo.png`

These are the default values in `projexcellent_config.json` and are a good place to store your own replacements.

## Dummy Demo Mode

`DummyProjecten/` is kept on purpose so users can preview report output before entering real data.

When `Projecten/` (or `paths.projects_dir`) has no project subfolders and
`runtime.use_dummy_projects_when_projects_empty=true`, the report automatically loads
`paths.dummy_projects_dir` (default: `DummyProjecten`).

## Single Source Of Configuration

All runtime settings are in `projexcellent_config.json`, including:
- report name/title
- person name (subtitle under title)
- company name/abbreviation used in report text
- projects folder location
- templates folder location
- reports output location
- profile photo path
- logo path
- optional hours-remaining workbook source (`paths.hours_remaining`)
- optional yearly capacity override (`hours.workable_hours_per_year`)
- optional weekly percent denominator (`hours.workable_hours_per_week_reference_value`)
- customizable color scheme (`color_scheme`)

Detailed field-by-field explanation is in `projexcellent_config_explanation.txt`.

No environment variables are required.

## Project Structure

Each project folder must follow:

```text
YYYY_NNNN_description/
  project_info.xlsx
  Deliverables/
  time_log.xlsx   (optional but recommended)
```

Validation includes:
- folder naming format (`YYYY_NNNN_description`)
- `project_id` in folder and `project_info.xlsx` must match
- `Deliverables/` folder must exist
- `status=Closed` requires `actual_end_date`
- `project_name` must be unique across projects (case-insensitive)

## Creating A New Project (Optional Helper)

Windows:
```bat
new_project.bat --counter 12 --slug sleep_study --project-name "Sleep Study"
```

macOS/Linux:
```bash
./new_project.command --counter 12 --slug sleep_study --project-name "Sleep Study"
```

The launcher calls `Code/new_project.py` and uses `projexcellent_config.json`.
If you run `new_project.bat` or `./new_project.command` without arguments, it now starts an interactive prompt sequence.

## Notes

- You can provide yearly-capacity data in two ways:
  - set `hours.workable_hours_per_year` in config (no workbook needed), or
  - provide a workbook via `paths.hours_remaining`.
- `paths.hours_remaining.excel_paths` accepts multiple paths so teammates can keep different local file names/locations; the first existing file is used.
- `paths.hours_remaining.sheet_name` lets you set the workbook sheet explicitly.
- A starter template is available at `Templates/hours_remaining_template.csv`.

## Special Project Role: Complete Missing Hours

Use this when you need to log hours on specific dates but cannot confidently map those hours to a real project yet.

How to enable:
- In that project’s `project_info.xlsx` (sheet `ProjectInfo`), add key `project_role` with value `complete_missing_hours`.
- Backward-compatible default is built in: folder/project name `2026_0000_Complete_Missing_Hours` is auto-detected as this role.

Behavior:
- Included in timeline and computed-metric calculations (so total workload stays realistic).
- Excluded from:
  - `Billed hours per project`
  - all deep-dive plots
  - projects overview outputs (HTML Projects tab and `projects_overview.csv`)


## Local configuration and generated data

Copy `projexcellent_config.example.json` to `projexcellent_config.json` and configure the local workspace before launching a report. The local configuration, configuration backup copies, personal branding files and generated `DummyProjecten/` workbooks remain on disk and are ignored by Git. Use the example as the portable configuration reference.


## Year-plan header

The yearly billed/remaining-hours header uses the report's `--asof` date in every week, two-week and month selection. Selecting an older month changes the period totals and lower charts; it keeps the header on the same year-to-date context. Current-month billed and remaining hours retain separate segments, and colours follow the configured year-plan palette.

Regression checks: `python -m pytest tests/test_year_plan.py -q` (requires pytest in the development environment). Tests use synthetic workbooks and the safe configuration example. `tests/validate_year_plan.cjs` optionally checks generated fixture reports with an existing Playwright/Chromium installation: `node tests/validate_year_plan.cjs REPORT_DIRECTORY PLOTLY_JS ARTIFACT_DIRECTORY`. The matching Plotly JavaScript bundle is in the Python installation's `plotly/package_data/plotly.min.js`. Test screenshots and generated reports belong outside Git.

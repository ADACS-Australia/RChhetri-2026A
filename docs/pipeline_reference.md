# Pipeline Reference

The Needle pipeline is a sequence of processing stages. Each stage can be configured by passing the appropriate configuration object to the pipeline via [NeedleConfig][needle.config.pipeline.NeedleConfig].

The pipeline is parallelised using Prefect and a Dask as a distributed task runner. This page describes the stages roughly in execution order and how they map to configuration.

### CASA Data Update

Updates the CASA measures data used by calibration and imaging.

**Configuration:** `data.casa_dir` in [NeedleConfig][needle.config.pipeline.NeedleConfig]

**Side Effects:** CASA measures data refreshed under the configured `data.casa_dir`.

### Beam Discovery & Setup

Scans the provided working directory for beam inputs. An input is either a target observation paired with a calibrator observation or calibration solution, or an already-calibrated measurement set. Each beam is then given its own `beamXX/` working directory.

**Configuration:** None

**Side Effects:** Observation files grouped and placed in their respective beam directories.

### Conversion

Beam inputs are converted to measurement set (`.ms`) format where they are not already in `.ms` format.

**Configuration:** None

**Side Effects:** Measurement sets created if the input was not already in `.ms` format.

### Flagging

Both the calibrator and target measurement sets are flagged for bad data/antennas. Uses CASA for flag operations.

**Configuration:** [FlagConfig][needle.config.flag.FlagConfig]

**Side Effects:** Calibrator and target `.ms` files updated in place.

### Pre-Calibration Diagnostics

Runs a quick diagnostic check on each beam before calibration. Beams that fail the check are dropped so that they do not consume further processing time.

**Configuration:** None

**Side Effects:** Diagnostic outputs and log entries for each beam.

### Calibration

Using the calibrator, determines calibration solutions and applies them to the target source in a new, calibrated target measurement set. Uses CASA for calibration operations.

**Configuration:** [SolveCalibrationConfig][needle.config.calibrate.SolveCalibrationConfig] and [ApplyCalibrationConfig][needle.config.calibrate.ApplyCalibrationConfig]

**Side Effects:** `.gcal` and `.bpcal` solutions created. Calibrated target `.ms` created.

### Inspection & Diagnostics

Runs an inspection on the beam inputs and outputs the results to a JSON file. The inspection records basic measurement-set information such as the number of integrations (used later for interval cleaning), observation time, and number of antennas.

Runs the diagnostics suite on the calibrator, target, calibrated target, and calibration solutions.

**Configuration:** None

**Side Effects:** Inspection `.json` files. Diagnostics plots and data written to their directories.

### Shallow Clean

A shallow CLEAN is performed on the calibrated target measurement set to produce an initial `.fits` image. Uses WSClean.

**Configuration:** [ShallowCleanConfig][needle.config.clean.ShallowCleanConfig]

**Side Effects:** WSClean output `.fits` files.

### Source Find & Masking

Finds sources in the shallow-cleaned image. Uses BANE for noise mapping and Aegean for the source finding algorithm. Creates a `.fits` mask over the sources.

**Configuration:** [SourceFindConfig][needle.config.source_find.SourceFindConfig] and [CreateMaskConfig][needle.config.mask.CreateMaskConfig]

**Side Effects:** Noise map, source information (`.json`), and source mask (`.fits`).

### Deep Clean

Performs a deep CLEAN on the image using the mask generated from the previous step.

**Configuration:** [DeepCleanConfig][needle.config.clean.DeepCleanConfig]

**Side Effects:** WSClean output `.fits` files.

> Setting `flow.skip_to_deep_clean` bypasses the shallow clean, source finding, and masking stages. In that mode WSClean's auto-masking is used instead, so `deep_clean.auto_mask` and `deep_clean.auto_threshold` (and the equivalent `interval_clean` options) must be set.

### Model Creation & Subtraction

Creates the `MODEL_DATA` column in the measurement set using WSClean's _predict_ functionality, then performs another CLEAN step to subtract the model from the data.

**Configuration:** [DeepCleanConfig][needle.config.clean.DeepCleanConfig] and [ModelSubtractCleanConfig][needle.config.clean.ModelSubtractCleanConfig]

**Side Effects:** `.model.fits` model file and WSClean output `.fits` files. Updates the measurement set in place.

### Image Selection

Chooses which image to carry forward for interval cleaning: the model-subtracted image when it is available, otherwise the deep-cleaned image.

**Configuration:** [ModelSubtractCleanConfig][needle.config.clean.ModelSubtractCleanConfig]

**Side Effects:** None; selects the image used by the interval clean.

### Interval Clean

Uses the measurement-set inspection to determine the number of data intervals, then performs a CLEAN on each interval using the subtracted-model data. The number of intervals is controlled by `flow.interval_tasks`.

**Configuration:** [IntervalCleanConfig][needle.config.clean.IntervalCleanConfig]

**Side Effects:** One `.fits` image for each interval of the dataset.

### Image Stack

After all interval cleans for a beam finish, combines that beam's interval images into a single HDF5 image stack.

**Configuration:** [ImageStackConfig][needle.config.imstack.ImageStackConfig]

**Side Effects:** One `.hdf5` image stack per beam, written alongside the interval images.

from __future__ import annotations

from abc import ABCMeta
from abc import abstractmethod
from decimal import Decimal
from typing import TYPE_CHECKING
from typing import Self
from typing import cast

if TYPE_CHECKING:
    import numpy as np

    from statbank.api_types import DelTabellType
    from statbank.api_types import KodelisteTypeParsed
    from statbank.api_types import KolonneStatistikkvariabelType
    from statbank.api_types import KolonneVariabelType
    from statbank.api_types import SuppressionCodeListType

import pandas as pd
import pyarrow as pa

from statbank.statbank_logger import logger

# Empty strings are accepted by Statbanken as intentional empty cells.
NANS = ["nan", "na", "none", ".", "<NA>", "NA"]


class StatbankValidateErrors(BaseExceptionGroup):
    """Use when raising errors stemming from the validators not running cleanly."""


class StatbankValidateError(ValueError):
    """A statbank validation error."""


class StatbankUttrekkValidators(metaclass=ABCMeta):
    """Split out from the main Uttrekk-class, this class contains all the validator-methods."""

    @property
    @abstractmethod
    def subtables(self: Self) -> dict[str, str]:
        """Names and descriptions of the individual "table-parts" that needs to be sent in as different DataFrames."""

    @property
    @abstractmethod
    def variables(self: Self) -> list[DelTabellType]:
        """Metadata about the columns in the different table-parts."""

    @property
    @abstractmethod
    def codelists(self: Self) -> dict[str, KodelisteTypeParsed]:
        """Metadata about column-contents, like formatting on time, or possible values ("codes")."""

    @property
    @abstractmethod
    def suppression(self: Self) -> list[SuppressionCodeListType] | None:
        """Details around extra columns which describe main column's "prikking", meaning their suppression-type."""

    def _validate_number_dataframes(self, data: dict[str, pd.DataFrame]) -> None:
        # Number subtables should match length of data-iterable
        if len(self.subtables.values()) != len(data.values()):
            error_msg = f"""Please put one or more pandas Dataframes in a dict as your data. Keys in the dict should be "deltabell-navn": {self.subtables.keys()}"""
            raise TypeError(error_msg)
        for k, df in data.items():
            if not isinstance(df, pd.DataFrame):
                error_msg = f"{k}'s value is not a dataframe"  # type: ignore[unreachable]
                raise TypeError(error_msg)

    def _validate_number_columns(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        # Number of columns in data must match beskrivelse
        for deltabell_num, deltabell in enumerate(self.variables):
            deltabell_navn = deltabell["deltabell"]
            col_num = len(deltabell["variabler"]) + len(
                deltabell["statistikkvariabler"],
            )  # Mangler prikke-kolonner?
            if "null_prikk_missing" in deltabell:
                col_num += len(deltabell["null_prikk_missing"])
            if "internasjonal_rapportering" in deltabell:
                col_num += len(deltabell["internasjonal_rapportering"])
            if len(data[deltabell_navn].columns) != col_num:
                error_msg = f"""
                            EXPECTING {col_num} COLUMNS IN DATAFRAME NUMBER {deltabell_num}:
                            {deltabell_navn}
                            BUT FOUND {len(data[deltabell_navn].columns)}
                            """
                validation_errors[f"col_count_data_{deltabell_num}"] = (
                    StatbankValidateError(
                        error_msg,
                    )
                )
        for k, v in validation_errors.items():
            if "col_count_data" in k:
                logger.warning(v)
                break
        else:
            logger.debug("Correct number of columns...")
        return validation_errors

    def _filter_away_suppressed_values(
        self,
        data: dict[str, pd.DataFrame],
    ) -> dict[str, pd.DataFrame]:
        """Creat a filtered copy of the data where suppressed values are replaced with pd.NA.

        Ensuring integer columns retain their nullable integer dtype (Int64).
        And that string has the nullable type (string[pyarrow]).
        """
        if not self.suppression:
            return data  # No suppression rules, return original data

        suppression_codes = {code["Kode"] for code in self.suppression}

        # Create a copy to avoid modifying original data
        filtered_data = {key: df.copy() for key, df in data.items()}

        for deltabell in self.variables:
            deltabell_name = deltabell["deltabell"]
            deltab_filter = filtered_data[deltabell_name]
            if "null_prikk_missing" in deltabell:
                for prikk in deltabell["null_prikk_missing"]:
                    suppression_num = int(prikk["kolonnenummer"])  # The col number
                    target_num = int(
                        prikk["gjelder_for__kolonner_nummer"],
                    )  # The col number

                    target_name = deltab_filter.columns[target_num - 1]
                    suppression_name = deltab_filter.columns[suppression_num - 1]

                    if _is_integer(deltab_filter[target_name]):
                        deltab_filter[target_name] = deltab_filter[target_name].astype(
                            "Int64",
                        )  # nullable type

                    if _is_string(deltab_filter[target_name]):
                        deltab_filter[target_name] = deltab_filter[target_name].astype(
                            "string[pyarrow]",
                        )  # nullable type

                    suppression_mask = deltab_filter[suppression_name].isin(
                        suppression_codes,
                    )

                    # Ensure suppression columns only contain valid suppression codes or NaN
                    deltab_filter.loc[~suppression_mask, suppression_name] = None

                    # Empty columns to pd.NA when they are suppressed
                    deltab_filter.loc[suppression_mask, target_name] = pd.NA

            filtered_data[deltabell_name] = deltab_filter
        return filtered_data

    def _check_for_literal_nans_in_strings(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        # Filter out suppressed values
        data_validate = self._filter_away_suppressed_values(data)
        for name, df in data_validate.items():
            string_df = df.select_dtypes(
                include=["object", "string", "string[pyarrow]"],
            )
            cat_df = df.select_dtypes(include=["category"])

            validation_errors = self._check_for_literal_nans_string_dtype(
                string_df,
                name,
                NANS,
                validation_errors,
            )
            validation_errors = self._check_for_literal_nans_categorical_dtype(
                cat_df,
                name,
                NANS,
                validation_errors,
            )

        return validation_errors

    @staticmethod
    def _check_for_literal_nans_string_dtype(
        string_df: pd.DataFrame,
        name: str,
        nans: list[str],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        if len(string_df.columns):
            for col in string_df.columns:
                try:
                    string_df[col].str.lower()
                except AttributeError as e:
                    logger.info(
                        f"""Found what looked like a string column: {name}, but cant use the .str accessor here?
                                Maybe its an object column with mixed dtypes in the cells? Dont use the object dtype?: Error: {e}""",
                    )
                    continue
                error_text = f"""{col} in {name} has strings, that look like NAs / empty cells,
                (In this list: {nans})
                Which have been converted to literal strings.
                Consider handeling your NAs before converting them to strings.
                Maybe with a .fillna("") before an .astype("string[pyarrow]") """
                nan_len = len(string_df[string_df[col].str.lower().isin(nans)])
                if nan_len:
                    validation_errors[f"contains_string_nans_{name}_{col}"] = (
                        StatbankValidateError(error_text)
                    )
                    logger.warning(error_text)
        return validation_errors

    @staticmethod
    def _check_for_literal_nans_categorical_dtype(
        cat_df: pd.DataFrame,
        name: str,
        nans: list[str],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        if len(cat_df.columns):
            for col in cat_df.columns:
                error_text = f"""{col} in {name} is a categorical but has strings,
                that look like NAs / empty cells,
                (In this list: {nans})
                Which have been converted to literal strings?
                Consider handeling your NAs before converting them to strings.
                Maybe with a .fillna("") before an .astype("string[pyarrow]") """
                nan_cats = [
                    cat for cat in cat_df[col].cat.categories if cat.lower() in nans
                ]
                if nan_cats:
                    validation_errors[
                        f"contains_string_nans_in_category_{name}_{col}"
                    ] = StatbankValidateError(error_text)
                    logger.warning(error_text)
        return validation_errors

    def _check_for_floats(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        for name, df in data.items():
            for col in df.select_dtypes("float").columns:
                error_text = f"""{col} in {name} is a float.
                Consider running the dict of dataframes through:
                data = uttrekksbeskrivelse.round_data(data),
                this rounds UP like SAS and Excel, not to-even as
                Python does otherwise."""
                validation_errors[f"contains_floats_{name}_{col}"] = (
                    StatbankValidateError(
                        error_text,
                    )
                )
                logger.warning(error_text)
        return validation_errors

    def _check_time_formats(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        data_validate = self._filter_away_suppressed_values(data)

        # Time-columns should follow time format
        for deltabell in self.variables:
            for variabel in deltabell["variabler"]:
                if "Kodeliste_text" in variabel and "format = " in variabel.get(
                    "Kodeliste_text",
                    "",
                ):
                    validation_errors = self._check_time_columns(
                        deltabell["deltabell"],
                        variabel,
                        data_validate,
                        validation_errors,
                    )
        for k in validation_errors:
            matches = [
                "time_non_digit_column",
                "character_match_column",
                "special_character_match_column",
                "time_single_length_format",
                "time_formatlength",
            ]
            if [x for x in matches if x in k]:
                break
        else:
            logger.debug("Timeformat validation ok.")

        return validation_errors

    def _check_time_same_values_in_deltabeller(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        # Time-columns should have same values in all deltabeller

        for deltabell in self.variables:
            for variabel in deltabell["variabler"]:
                if "Kodeliste_text" in variabel and "format = " in variabel.get(
                    "Kodeliste_text",
                    "",
                ):
                    validation_errors = (
                        self._check_time_same_values_in_deltabeller_data(
                            deltabell,
                            variabel,
                            data,
                            validation_errors,
                        )
                    )

        return validation_errors

    @staticmethod
    def _check_time_same_values_in_deltabeller_data(
        deltabell: DelTabellType,
        variabel: KolonneVariabelType,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        found: list[str] = []
        col_num = int(variabel["kolonnenummer"]) - 1
        for del_data in data.values():
            unique_times = [str(x) for x in del_data.iloc[:, col_num].unique()]
            if found == []:
                found = unique_times
            else:
                times_missing = [x for x in found if x not in unique_times]
                times_extra = [x for x in unique_times if x not in found]
                if times_missing:
                    validation_errors[
                        f"time_missing_in_deltabell_{deltabell['deltabell']}"
                    ] = StatbankValidateError(
                        f"""Time(s) {times_missing} missing in deltabell {deltabell["deltabell"]}""",
                    )
                if times_extra:
                    validation_errors[
                        f"time_extra_in_deltabell_{deltabell['deltabell']}"
                    ] = StatbankValidateError(
                        f"""Time(s) {times_extra} extra in deltabell {deltabell["deltabell"]}""",
                    )
        return validation_errors

    def _check_time_columns(
        self,
        deltabell_name: str,
        variabel: KolonneVariabelType,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        col_num = int(variabel["kolonnenummer"]) - 1
        timeformat_raw = (
            variabel["Kodeliste_text"].split(" format = ")[1].strip().replace("Å", "å")
        )
        col_str = data[deltabell_name].iloc[:, col_num].astype("string[pyarrow]")
        col_lengths = col_str.str.len()
        # Check length of column matches length of format
        non_na_lengths = col_lengths.dropna()
        if len(non_na_lengths.unique()) > 1:
            lengths_display = _format_unique_lengths(non_na_lengths)
            validation_errors[f"time_single_length_format_{col_num}"] = (
                StatbankValidateError(
                    f"Column number {col_num} in DataFrame {deltabell_name} does not have "
                    f"a single time format in the shape: {timeformat_raw} "
                    f"(found lengths: {lengths_display})",
                )
            )
        length_mismatch_mask = (col_lengths != len(timeformat_raw)).fillna(value=True)
        if length_mismatch_mask.any():
            found_lengths = _format_unique_lengths(col_lengths[length_mismatch_mask])
            sample_values = _format_sample_values(col_str[length_mismatch_mask])
            validation_errors[f"time_formatlength_{col_num}"] = StatbankValidateError(
                f"Column number {col_num} in DataFrame {deltabell_name} does not match "
                f"time format in the shape: {timeformat_raw} "
                f"(expected length {len(timeformat_raw)}, found length(s): {found_lengths}; "
                f"sample value(s): {sample_values})",
            )

        validation_errors = self._check_time_nums(
            timeformat_raw,
            deltabell_name,
            col_num,
            data,
            validation_errors,
        )
        validation_errors = self._check_time_chars(
            timeformat_raw,
            deltabell_name,
            col_num,
            data,
            validation_errors,
        )
        return self._check_time_specials(
            timeformat_raw,
            deltabell_name,
            col_num,
            data,
            validation_errors,
        )

    @staticmethod
    def _check_time_nums(
        timeformat_raw: str,
        deltabell_name: str,
        col_num: int,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        nums: list[int] = [i for i, c in enumerate(timeformat_raw) if c.islower()]
        col_validate = data[deltabell_name].iloc[:, col_num].astype("string[pyarrow]")
        for num in nums:
            is_digit_mask = col_validate.str[num].str.isdigit().fillna(value=False)
            if not is_digit_mask.all():
                sample_values = _format_sample_values(col_validate[~is_digit_mask])
                validation_errors[f"time_non_digit_column{col_num}"] = (
                    StatbankValidateError(
                        f"Character number {num} in column {col_num} in DataFrame {deltabell_name}, "
                        f"does not match format {timeformat_raw} "
                        f"(expected digit, sample value(s): {sample_values})",
                    )
                )
                break
        return validation_errors

    @staticmethod
    def _check_time_chars(
        timeformat_raw: str,
        deltabell_name: str,
        col_num: int,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        chars: dict[int, str] = {
            i: c for i, c in enumerate(timeformat_raw) if c.isupper()
        }
        if chars:
            col_validate = (
                data[deltabell_name].iloc[:, col_num].astype("string[pyarrow]")
            )
            for i, char in chars.items():
                char_match_mask = (col_validate.str[i] == char).fillna(value=False)
                if not char_match_mask.all():
                    sample_values = _format_sample_values(
                        col_validate[~char_match_mask],
                    )
                    validation_errors[f"character_match_column{col_num}"] = (
                        StatbankValidateError(
                            f"Should be capitalized character? Character {char}, character number {i} "
                            f"in column {col_num} in DataFrame {deltabell_name}, "
                            f"does not match format {timeformat_raw} "
                            f"(sample value(s): {sample_values})",
                        )
                    )
                    break
        return validation_errors

    @staticmethod
    def _check_time_specials(
        timeformat_raw: str,
        deltabell_name: str,
        col_num: int,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        specials: dict[int, str] = {
            i: c for i, c in enumerate(timeformat_raw) if not c.isalnum()
        }
        if specials:
            col_validate = (
                data[deltabell_name].iloc[:, col_num].astype("string[pyarrow]")
            )
            for i, special in specials.items():
                special_match_mask = (col_validate.str[i] == special).fillna(
                    value=False,
                )
                if not special_match_mask.all():
                    sample_values = _format_sample_values(
                        col_validate[~special_match_mask],
                    )
                    validation_errors[f"special_character_match_column{col_num}"] = (
                        StatbankValidateError(
                            f"Should be the special character {special}, character number {i} "
                            f"in column {col_num} in DataFrame {deltabell_name}, "
                            f"does not match format {timeformat_raw} "
                            f"(sample value(s): {sample_values})",
                        )
                    )
                    break
        return validation_errors

    def _check_suppression(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        if self.suppression:
            prikk_codes = [code["Kode"] for code in self.suppression]
            prikk_codes += [""]
            validation_errors = self._check_suppression_variables(
                data,
                prikk_codes,
                validation_errors,
            )
        for k in validation_errors:
            if "prikke_character_match_column" in k:
                break
        else:
            logger.debug(
                "suppression-codes validation ok / No prikke-columns in use.",
            )

        return validation_errors

    def _check_suppression_variables(
        self,
        data: dict[str, pd.DataFrame],
        prikk_codes: list[str],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        for deltabell in self.variables:
            deltabell_name = deltabell["deltabell"]
            if "null_prikk_missing" in deltabell:
                for prikk_col in deltabell["null_prikk_missing"]:
                    col_num = int(prikk_col["kolonnenummer"]) - 1
                    if not all(
                        data[deltabell_name].iloc[:, col_num].isin(prikk_codes),
                    ):
                        validation_errors[f"prikke_character_match_column{col_num}"] = (
                            StatbankValidateError(
                                f"Prikke-code not among allowed prikkecodes: {prikk_codes}, in column {col_num} in DataFrame {deltabell_name}.",
                            )
                        )
        return validation_errors

    def _check_unique_combinations_categories_times(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        # Remove suppressed values first
        data_validate = self._filter_away_suppressed_values(data)
        # Get column-numbers containing categorical values per deltabell
        for deltabell in self.variables:
            category_col_nums = [
                int(var["kolonnenummer"]) - 1 for var in deltabell["variabler"]
            ]
            df_colcheck = data_validate[deltabell["deltabell"]].iloc[
                :,
                category_col_nums,
            ]
            if df_colcheck.duplicated().any():
                validation_errors[
                    f"duplicate_categorical_time_groups_{deltabell['deltabell']}"
                ] = StatbankValidateError(
                    f"There seems to be duplicate rows across the categorical values (including time) in deltabell {deltabell['deltabell']}.",
                )
        for k in validation_errors:
            if "duplicate_categorical_time_groups" in k:
                break
        else:
            logger.debug(
                "Found no duplicate combinations of categorical columns",
            )

        return validation_errors

    def _get_check_codes(self) -> dict[str, dict[str, list[str]]]:
        check_codes: dict[str, dict[str, list[str]]] = {}
        for deltabell in self.variables:
            deltabell_navn = deltabell["deltabell"]
            check_codes[deltabell_navn] = {}
            for variabel in deltabell["variabler"]:
                if (
                    "Kodeliste_id" in variabel
                    and variabel.get("Kodeliste_id", "") != "-"
                ):
                    check_codes[deltabell_navn][variabel["kolonnenummer"]] = list(
                        self.codelists[variabel["Kodeliste_id"]]["koder"].keys(),
                    )
        return check_codes

    def _category_columns_are_strings(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        categorycode_not_string = []
        check_codes = self._get_check_codes()
        for deltabell_name, variabel in check_codes.items():
            for col_num in variabel:
                col = data[deltabell_name].iloc[:, int(col_num) - 1]
                if not _is_string(col):
                    categorycode_not_string += [
                        f"""{col_num} is a categorical column, but is not a string columns?
                            Convert the column to string before validating / transferring.
                            {col_num}, in deltabell {deltabell_name}""",
                    ]
        if categorycode_not_string:
            logger.warning("Codes in data, outside codelist:")
            logger.warning("\n".join(categorycode_not_string))
            validation_errors["categorycode_outside"] = StatbankValidateError(
                categorycode_not_string,
            )
        else:
            logger.debug(
                "All categorical columns are string, thats correct.",
            )
        return validation_errors

    def _category_code_usage(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
        ignore_codes_not_in_data: bool = False,
    ) -> dict[str, StatbankValidateError]:
        if not ignore_codes_not_in_data:
            validation_errors = self._check_category_code_usage_missing(
                data,
                validation_errors,
            )
        return self._check_category_code_usage_outside(
            data,
            validation_errors,
        )

    def _check_category_code_usage_missing(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        categorycode_missing = []
        check_codes = self._get_check_codes()
        for deltabell_name, variabel in check_codes.items():
            for col_num, codelist in variabel.items():
                col = data[deltabell_name].iloc[:, int(col_num) - 1]
                col_unique = col.unique()

                for kod in codelist:
                    if kod not in col_unique:
                        categorycode_missing += [
                            f"""Code {kod} missing from column number
                            {col_num}, in deltabell {deltabell_name}""",
                        ]
        # No values outside, warn of missing from codelists on categorical columns
        if categorycode_missing:
            logger.info(
                """Category codes missing from data (This is ok,
            just make sure missing data is intentional):""",
            )
            logger.info("\n".join(categorycode_missing))
        else:
            logger.debug("No codes missing from categorical columns.")
        return validation_errors

    def _check_category_code_usage_outside(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        check_codes = self._get_check_codes()
        categorycode_outside = []
        for deltabell_name, variabel in check_codes.items():
            for col_num, codelist in variabel.items():
                col = data[deltabell_name].iloc[:, int(col_num) - 1]
                col_unique = col.unique()
                for kod in col_unique:
                    if kod not in codelist and " " in kod:
                        categorycode_outside += [
                            f"""{kod} contains spaces, should it?
                            The exact code "{kod}" (including spaces) is in the data, but not in uttrekksbeskrivelse,
                            add to statbank admin? From column number
                            {col_num}, in deltabell {deltabell_name}""",
                        ]
                    elif kod not in codelist:
                        categorycode_outside += [
                            f"""Code {kod} in data, but not in uttrekksbeskrivelse,
                            add to statbank admin? From column number
                            {col_num}, in deltabell {deltabell_name}""",
                        ]
        if categorycode_outside:
            logger.warning("Codes in data, outside codelist:")
            logger.warning("\n".join(categorycode_outside))
            validation_errors["categorycode_outside"] = StatbankValidateError(
                categorycode_outside,
            )
        else:
            logger.debug(
                "No codes in categorical columns outside codelist.",
            )
        return validation_errors

    def _check_statistikkvar_numerical(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        # Remove suppressed values first
        data_to_validate = self._filter_away_suppressed_values(data)

        for deltabell in self.variables:
            deltabell_name = deltabell["deltabell"]
            for variabel in deltabell["statistikkvariabler"]:
                col_num = int(variabel["kolonnenummer"]) - 1
                col = data_to_validate[deltabell_name].iloc[:, col_num].copy()
                if _is_string(col):
                    col = col.str.replace(",", ".", regex=False).mask(
                        col == "",
                    )  # Empty cells is ok, because Statbanken allows it?

                # Check if can be converted to float and int
                try:
                    col.astype("Float64")
                except ValueError as e:
                    try:
                        error_msg = f"Column {col_num} is not numeric."
                        raise StatbankValidateError(error_msg) from e  # noqa: TRY301
                    except StatbankValidateError as e:
                        validation_errors[
                            f"statistikkvar_not_numerical_column{col_num}"
                        ] = e

        return validation_errors

    def _check_rounding(
        self,
        data: dict[str, pd.DataFrame],
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        """If a column should have a set number of decimals, check if its a string, and how many places are used after the decimal seperator: ","."""
        for deltabell in self.variables:
            deltabell_name = deltabell["deltabell"]
            for variabel in deltabell["statistikkvariabler"]:
                validation_errors = self._check_rounding_per_variable(
                    variabel,
                    data,
                    deltabell_name,
                    validation_errors,
                )
        return validation_errors

    def _check_rounding_per_variable(
        self,
        variabel: KolonneStatistikkvariabelType,
        data: dict[str, pd.DataFrame],
        deltabell_name: str,
        validation_errors: dict[str, StatbankValidateError],
    ) -> dict[str, StatbankValidateError]:
        data_to_validate = self._filter_away_suppressed_values(data)
        col_num = int(variabel["kolonnenummer"])
        decimal_num = int(variabel["Antall_lagrede_desimaler"])
        column = data_to_validate[deltabell_name].iloc[:, col_num - 1]

        if column.isna().all():
            return validation_errors

        if pd.api.types.is_float_dtype(column.dtype):
            error_msg = f"""Consider converting column {col_num} in {deltabell_name} from a
            non-rounded float to a string with this method:
            data = uttrekksbeskrivelse.round_data(data),
            this rounds UP like SAS and Excel, not to-even as
            Python does otherwise."""
            validation_errors[f"rounding_error_{deltabell_name}_{col_num}"] = (
                StatbankValidateError(error_msg)
            )
            logger.warning(error_msg)
            return validation_errors

        if column.map(lambda x: isinstance(x, Decimal), na_action="ignore").any():
            array = pa.array(column, from_pandas=True)
            column = pd.Series(pd.arrays.ArrowExtensionArray(array), name=column.name)

        if _is_integer(column):
            if decimal_num != 0:
                error_msg = f"""The column {col_num} in {deltabell_name} should have {decimal_num} decimal places, but is an integer column."""
                validation_errors[f"rounding_error_{deltabell_name}_{col_num}"] = (
                    StatbankValidateError(error_msg)
                )
                logger.warning(error_msg)
            return validation_errors

        if isinstance(column.dtype, pd.ArrowDtype) and pa.types.is_decimal(
            column.dtype.pyarrow_dtype,
        ):
            pyarrow_dtype = cast(
                (pa.Decimal128Type | pa.Decimal256Type),
                column.dtype.pyarrow_dtype,
            )
            if pyarrow_dtype.scale != decimal_num:
                error_msg = f"""The column {col_num} in {deltabell_name} should be rounded to {decimal_num} decimal places, has {pyarrow_dtype.scale} decimal places."""
                validation_errors[f"rounding_error_{deltabell_name}_{col_num}"] = (
                    StatbankValidateError(error_msg)
                )
                logger.warning(error_msg)

            return validation_errors

        col_decimals = (
            column.str.replace(".", ",", regex=False)
            .str.partition(",")
            .iloc[:, -1]
            .str.len()
        )
        if (col_decimals != decimal_num).any(skipna=True):
            error_msg = f"""The string column {col_num} in {deltabell_name} should be rounded to {decimal_num} decimal places."""
            validation_errors[f"rounding_error_{deltabell_name}_{col_num}"] = (
                StatbankValidateError(error_msg)
            )
            logger.warning(error_msg)

        return validation_errors


def _format_unique_lengths(lengths: pd.Series) -> str:
    """Format unique string lengths for time-validation error messages."""
    return ", ".join(
        "NA" if pd.isna(length) else str(length) for length in lengths.unique()
    )


def _format_sample_values(values: pd.Series, limit: int = 5) -> str:
    """Format a bounded sample of offending values for time-validation error messages."""
    return ", ".join(
        "NA" if pd.isna(value) else repr(str(value))
        for value in values.unique()[:limit]
    )


def _is_integer(col: pd.Series) -> bool | np.bool_:
    """Checks if a column is an integer type.

    pd.api.types.is_integer_dtype don't consider object columns with only integers as a integer type.
    """
    datatype = col.dtype
    return (pd.api.types.is_integer_dtype(datatype)) or (
        pd.api.types.is_object_dtype(col)
        and col.map(lambda x: isinstance(x, int), na_action="ignore").all()
    )


def _is_string(col: pd.Series) -> bool | np.bool_:
    """Checks if a column is a string type.

    While pd.api.types.is_string_dtype do check if all instances is string, if the dtype is "object"
    like we do here, it explitely don't skip null values while performing that check.
    """
    return (pd.api.types.is_string_dtype(col)) or (
        pd.api.types.is_object_dtype(col)
        and col.map(lambda x: isinstance(x, str), na_action="ignore").all()
    )

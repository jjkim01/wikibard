package com.tony.pelton.architecture;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;

@AnalyzeClasses(packages = "com.tony.pelton", importOptions = ImportOption.DoNotIncludeTests.class)
class HexagonalArchitectureTest {

	@ArchTest
	static final ArchRule coreDependsOnlyOnJavaAndItself = classes()
			.that().resideInAPackage("com.tony.pelton.core..")
			.should().onlyDependOnClassesThat().resideInAnyPackage("com.tony.pelton.core..", "java..");

}

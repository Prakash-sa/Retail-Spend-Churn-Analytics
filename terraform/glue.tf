resource "aws_glue_catalog_database" "dw" {
  name = "${var.project}_${var.environment}_dw"
}
